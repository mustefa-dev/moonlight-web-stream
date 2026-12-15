use std::{
    collections::HashMap,
    future::pending,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use actix_web::{HttpResponse, post, web::Query};
use bytes::Bytes;
use moonlight_common::stream::{
    audio::{AudioFrame, OpusMultistreamConfig},
    control::{ActiveGamepads, ControllerButtons},
    proto::{control::packet::ControlPacket, video::frame::OwnedVideoFrame},
    video::VideoSetup,
};
use serde::Deserialize;
use tokio::{select, sync::mpsc, time::interval};
use tracing::{debug, info, warn};
use webrtc::{
    data_channel::DataChannel,
    peer_connection::{PeerConnection, RTCPeerConnectionState},
};

use crate::{
    api::stream::webrtc::{
        WebRtcHandler,
        audio::AudioChannel,
        control::{ControlChannel, ControlChannelEvent},
        video::{VideoChannel, VideoChannelEvent},
    },
    app::{AppError, host::HostId, user::AuthenticatedUser},
};

pub const JOIN_HEADER: &str = "x-cg-join";
pub const PLACES_HEADER: &str = "x-cg-places";
pub const FRIEND_HEADER: &str = "x-cg-friend";
const FIRST_GUEST_PAD: u8 = 4;
const MAX_GUESTS: usize = 3;
const GUEST_QUEUE: usize = 256;
const MAX_PADS: u32 = 4;
const REFRESH_GAP: Duration = Duration::from_secs(2);

pub enum ToGuest {
    Video(Arc<OwnedVideoFrame>),
    Audio(AudioFrame<Bytes>),
    Control(ControlPacket),
}

pub enum FromGuest {
    Joined {
        id: u32,
        media: mpsc::Sender<ToGuest>,
        places: usize,
        friend: String,
    },
    Stalled {
        id: u32,
    },
    Resumed {
        id: u32,
    },
    Input {
        id: u32,
        packet: ControlPacket,
    },
    NeedIdr,
    Kick {
        friend: Option<String>,
    },
    Left {
        id: u32,
    },
}

#[derive(Clone)]
pub struct RoomInfo {
    pub video_setup: VideoSetup,
    pub audio_config: OpusMultistreamConfig,
    pub app_title: Option<String>,
    pub to_host: mpsc::UnboundedSender<FromGuest>,
}

static ROOMS: LazyLock<Mutex<HashMap<(u32, u32), RoomInfo>>> = LazyLock::new(Default::default);
static NEXT_GUEST: LazyLock<Mutex<u32>> = LazyLock::new(Default::default);

pub fn open(
    key: (u32, u32),
    video_setup: VideoSetup,
    audio_config: OpusMultistreamConfig,
    app_title: Option<String>,
) -> Room {
    let (to_host, from_guests) = mpsc::unbounded_channel();
    ROOMS.lock().expect("lock rooms").insert(
        key,
        RoomInfo {
            video_setup,
            audio_config,
            app_title,
            to_host: to_host.clone(),
        },
    );
    Room {
        key,
        to_host,
        from_guests,
        guests: HashMap::new(),
        host_pads: ActiveGamepads::empty(),
        refreshed: None,
    }
}

pub fn find(key: (u32, u32)) -> Option<RoomInfo> {
    ROOMS
        .lock()
        .expect("lock rooms")
        .get(&key)
        .filter(|room| !room.to_host.is_closed())
        .cloned()
}

static PORT_TURN: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

pub fn next_port_turn() -> u32 {
    PORT_TURN.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

pub fn port_order(min: u16, max: u16, turn: u32) -> impl Iterator<Item = u16> {
    let size = u32::from(max.saturating_sub(min)) + 1;
    (0..size).map(move |step| min + ((turn % size + step) % size) as u16)
}

pub fn next_guest_id() -> u32 {
    let mut next = NEXT_GUEST.lock().expect("lock guest ids");
    *next += 1;
    *next
}

struct Guest {
    media: mpsc::Sender<ToGuest>,
    pads: ActiveGamepads,
    numbers: HashMap<u8, u8>,
    stalled: bool,
    friend: String,
}

pub struct Room {
    key: (u32, u32),
    to_host: mpsc::UnboundedSender<FromGuest>,
    pub from_guests: mpsc::UnboundedReceiver<FromGuest>,
    guests: HashMap<u32, Guest>,
    host_pads: ActiveGamepads,
    refreshed: Option<Instant>,
}

impl Drop for Room {
    fn drop(&mut self) {
        let mut rooms = ROOMS.lock().expect("lock rooms");
        if rooms
            .get(&self.key)
            .is_some_and(|room| room.to_host.same_channel(&self.to_host))
        {
            rooms.remove(&self.key);
        }
    }
}

impl Room {
    fn all_pads(&self) -> ActiveGamepads {
        self.guests
            .values()
            .fold(self.host_pads, |pads, guest| pads | guest.pads)
    }

    pub fn host_input(&mut self, packet: &mut ControlPacket) {
        track_pads(&mut self.host_pads, packet);
        set_mask(packet, self.all_pads());
    }

    pub fn handle(&mut self, message: FromGuest) -> (Vec<ControlPacket>, bool) {
        match message {
            FromGuest::Joined {
                id,
                media,
                places,
                friend,
            } => {
                let mut packets = Vec::new();
                if self.guests.len() >= places.min(MAX_GUESTS) {
                    let Some(gone) = self
                        .guests
                        .iter()
                        .find(|(_, guest)| guest.stalled)
                        .map(|(id, _)| *id)
                    else {
                        warn!(guest = id, "the game is full");
                        return (Vec::new(), false);
                    };
                    packets = self.drop_guest(gone);
                }
                info!(guest = id, "guest joined the stream");
                self.guests.insert(
                    id,
                    Guest {
                        media,
                        pads: ActiveGamepads::empty(),
                        numbers: HashMap::new(),
                        stalled: false,
                        friend,
                    },
                );
                (packets, true)
            }
            FromGuest::Stalled { id } => {
                let Some(guest) = self.guests.get_mut(&id) else {
                    return (Vec::new(), false);
                };
                guest.stalled = true;
                let pads = guest.pads;
                (self.centred(pads, self.all_pads()), false)
            }
            FromGuest::Resumed { id } => {
                if let Some(guest) = self.guests.get_mut(&id) {
                    guest.stalled = false;
                }
                (Vec::new(), false)
            }
            FromGuest::Input { id, mut packet } => {
                if !self.guests.contains_key(&id) || !guest_may_send(&packet) {
                    return (Vec::new(), false);
                }
                if !self.renumber(id, &mut packet) {
                    return (Vec::new(), false);
                }
                set_mask(&mut packet, self.all_pads());
                (vec![packet], false)
            }
            FromGuest::NeedIdr => (Vec::new(), self.may_refresh()),
            FromGuest::Kick { friend } => {
                let chosen: Vec<u32> = self
                    .guests
                    .iter()
                    .filter(|(_, guest)| friend.as_ref().is_none_or(|one| *one == guest.friend))
                    .map(|(id, _)| *id)
                    .collect();
                let packets = chosen
                    .into_iter()
                    .flat_map(|id| self.drop_guest(id))
                    .collect();
                (packets, false)
            }
            FromGuest::Left { id } => (self.drop_guest(id), false),
        }
    }

    fn free_number(&self) -> Option<u8> {
        let taken = self.all_pads();
        if taken.bits().count_ones() >= MAX_PADS {
            return None;
        }
        (FIRST_GUEST_PAD..16).find(|number| {
            ActiveGamepads::from_id(*number).is_some_and(|pad| !taken.contains(pad))
                && !self
                    .guests
                    .values()
                    .any(|guest| guest.numbers.values().any(|used| used == number))
        })
    }

    fn renumber(&mut self, id: u32, packet: &mut ControlPacket) -> bool {
        let Some(theirs) = guest_number(packet) else {
            return false;
        };
        let stays = match packet {
            ControlPacket::ControllerState {
                active_gamepad_mask,
                ..
            } => {
                ActiveGamepads::from_id(theirs).is_some_and(|pad| active_gamepad_mask.contains(pad))
            }
            _ => true,
        };
        let known = self
            .guests
            .get(&id)
            .and_then(|guest| guest.numbers.get(&theirs).copied());
        let Some(ours) = known.or_else(|| if stays { self.free_number() } else { None }) else {
            return false;
        };
        let Some(guest) = self.guests.get_mut(&id) else {
            return false;
        };
        if let Some(pad) = ActiveGamepads::from_id(ours) {
            guest.pads.set(pad, stays);
        }
        if stays {
            guest.numbers.insert(theirs, ours);
        } else {
            guest.numbers.remove(&theirs);
        }
        set_number(packet, ours);
        true
    }

    fn drop_guest(&mut self, id: u32) -> Vec<ControlPacket> {
        let Some(guest) = self.guests.remove(&id) else {
            return Vec::new();
        };
        info!(guest = id, "guest left the stream");
        self.centred(guest.pads, self.all_pads())
    }

    fn centred(&self, pads: ActiveGamepads, plugged: ActiveGamepads) -> Vec<ControlPacket> {
        (0..16u8)
            .filter(|number| ActiveGamepads::from_id(*number).is_some_and(|pad| pads.contains(pad)))
            .map(|number| {
                ControlPacket::controller_state(
                    plugged,
                    number as i16,
                    ControllerButtons::empty(),
                    0.0,
                    0.0,
                    0.0,
                    0.0,
                    0.0,
                    0.0,
                )
            })
            .collect()
    }

    pub fn video(&mut self, frame: &Arc<OwnedVideoFrame>) -> bool {
        let mut lost = false;
        for guest in self.guests.values() {
            lost |= guest.media.try_send(ToGuest::Video(frame.clone())).is_err();
        }
        lost && self.may_refresh()
    }

    fn may_refresh(&mut self) -> bool {
        if self.refreshed.is_some_and(|at| at.elapsed() < REFRESH_GAP) {
            return false;
        }
        self.refreshed = Some(Instant::now());
        true
    }

    pub fn audio(&mut self, frame: &AudioFrame<Bytes>) {
        for guest in self.guests.values() {
            let _ = guest.media.try_send(ToGuest::Audio(AudioFrame {
                timestamp: frame.timestamp,
                buffer: frame.buffer.clone(),
            }));
        }
    }

    pub fn server_packet(&mut self, packet: &ControlPacket) -> bool {
        match packet {
            ControlPacket::ControllerRumbleData {
                controller_number, ..
            }
            | ControlPacket::ControllerRumbleTriggers {
                controller_number, ..
            } => {
                if *controller_number < FIRST_GUEST_PAD as u16 {
                    return true;
                }
                for guest in self.guests.values() {
                    let theirs = guest
                        .numbers
                        .iter()
                        .find(|(_, ours)| **ours as u16 == *controller_number);
                    if let Some((theirs, _)) = theirs {
                        let _ = guest
                            .media
                            .try_send(ToGuest::Control(rumble_for(packet, *theirs)));
                    }
                }
                false
            }
            ControlPacket::HdrMode { .. } | ControlPacket::ServerTermination { .. } => {
                for guest in self.guests.values() {
                    let _ = guest.media.try_send(ToGuest::Control(packet.clone()));
                }
                true
            }
            _ => true,
        }
    }
}

fn rumble_for(packet: &ControlPacket, number: u8) -> ControlPacket {
    let mut copy = packet.clone();
    if let ControlPacket::ControllerRumbleData {
        controller_number, ..
    }
    | ControlPacket::ControllerRumbleTriggers {
        controller_number, ..
    } = &mut copy
    {
        *controller_number = number as u16;
    }
    copy
}

fn guest_number(packet: &ControlPacket) -> Option<u8> {
    match packet {
        ControlPacket::ControllerArrival {
            controller_number, ..
        }
        | ControlPacket::ControllerBattery {
            controller_number, ..
        }
        | ControlPacket::ControllerMotion {
            controller_number, ..
        }
        | ControlPacket::ControllerTouch {
            controller_number, ..
        } => Some(*controller_number),
        ControlPacket::ControllerState {
            controller_number, ..
        } => u8::try_from(*controller_number).ok(),
        _ => None,
    }
}

fn set_number(packet: &mut ControlPacket, number: u8) {
    match packet {
        ControlPacket::ControllerArrival {
            controller_number, ..
        }
        | ControlPacket::ControllerBattery {
            controller_number, ..
        }
        | ControlPacket::ControllerMotion {
            controller_number, ..
        }
        | ControlPacket::ControllerTouch {
            controller_number, ..
        } => *controller_number = number,
        ControlPacket::ControllerState {
            controller_number, ..
        } => *controller_number = number as i16,
        _ => {}
    }
}

fn guest_may_send(packet: &ControlPacket) -> bool {
    guest_number(packet).is_some_and(|number| (FIRST_GUEST_PAD..16).contains(&number))
}

fn track_pads(pads: &mut ActiveGamepads, packet: &ControlPacket) {
    match packet {
        ControlPacket::ControllerArrival {
            controller_number, ..
        } => {
            if let Some(pad) = ActiveGamepads::from_id(*controller_number) {
                pads.insert(pad);
            }
        }
        ControlPacket::ControllerState {
            controller_number,
            active_gamepad_mask,
            ..
        } => {
            if let Some(pad) = ActiveGamepads::from_id(*controller_number as u8) {
                pads.set(pad, active_gamepad_mask.contains(pad));
            }
        }
        _ => {}
    }
}

fn set_mask(packet: &mut ControlPacket, mask: ActiveGamepads) {
    if let ControlPacket::ControllerState {
        active_gamepad_mask,
        ..
    } = packet
    {
        *active_gamepad_mask = mask;
    }
}

#[derive(Deserialize)]
pub struct KickQuery {
    host_id: u32,
    app_id: u32,
    friend: Option<String>,
}

#[post("/host/kick")]
pub async fn kick_guests(
    mut user: AuthenticatedUser,
    query: Query<KickQuery>,
) -> Result<HttpResponse, AppError> {
    user.host(HostId(query.host_id)).await?;
    Ok(match find((query.host_id, query.app_id)) {
        Some(room) => {
            let _ = room.to_host.send(FromGuest::Kick {
                friend: query.friend.clone(),
            });
            HttpResponse::NoContent().finish()
        }
        None => HttpResponse::NotFound().finish(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn guest_loop(
    id: u32,
    to_host: mpsc::UnboundedSender<FromGuest>,
    peer: Arc<dyn PeerConnection>,
    mut audio_channel: AudioChannel,
    mut video_channel: VideoChannel,
    mut control_channel: ControlChannel,
    mut on_data_channel: mpsc::UnboundedReceiver<Arc<dyn DataChannel>>,
    handler: Arc<WebRtcHandler>,
    places: usize,
    friend: String,
) -> Result<(), AppError> {
    let (media_sender, mut media) = mpsc::channel(GUEST_QUEUE);
    let mut joined = false;
    let mut media_sender = Some(media_sender);
    let mut tick = interval(Duration::from_secs(1));
    let mut stalled = false;
    let mut friend = Some(friend);

    let result = loop {
        let peer_state = { *handler.peer_state.lock().expect("lock peer state") };
        match peer_state {
            RTCPeerConnectionState::Connected => {
                if stalled {
                    stalled = false;
                    let _ = to_host.send(FromGuest::Resumed { id });
                }
                if !joined && let Some(media) = media_sender.take() {
                    joined = true;
                    if to_host
                        .send(FromGuest::Joined {
                            id,
                            media,
                            places,
                            friend: friend.take().unwrap_or_default(),
                        })
                        .is_err()
                    {
                        break Ok(());
                    }
                }
            }
            RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed => break Ok(()),
            RTCPeerConnectionState::Disconnected if joined && !stalled => {
                stalled = true;
                let _ = to_host.send(FromGuest::Stalled { id });
            }
            _ => {}
        }
        if to_host.is_closed() {
            break Ok(());
        }

        select! {
            _ = tick.tick() => {}
            Some(data_channel) = async { if on_data_channel.is_closed() { pending().await } else { on_data_channel.recv().await } } => {
                let label = data_channel.label().await?;
                control_channel.try_add_channel(&label, &data_channel);
            }
            message = async { if joined { media.recv().await } else { pending().await } } => {
                match message {
                    Some(ToGuest::Video(frame)) => video_channel.on_frame(frame),
                    Some(ToGuest::Audio(frame)) => audio_channel.on_frame(frame),
                    Some(ToGuest::Control(packet)) => {
                        if let ControlPacket::HdrMode { enabled, sunshine } = &packet {
                            video_channel.set_hdr_enabled(*enabled, *sunshine);
                        }
                        control_channel.send(packet);
                    }
                    None => {
                        debug!("the host stream ended");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        break Ok(());
                    }
                }
            }
            event = video_channel.drive() => {
                match event {
                    Ok(VideoChannelEvent::SignalIdr) => {
                        let _ = to_host.send(FromGuest::NeedIdr);
                    }
                    Err(err) => break Err(err),
                }
            }
            event = control_channel.drive() => {
                match event {
                    Ok(ControlChannelEvent::Packet(packet)) => {
                        let _ = to_host.send(FromGuest::Input { id, packet });
                    }
                    Ok(ControlChannelEvent::Closed) => break Ok(()),
                    Err(err) => break Err(err),
                }
            }
        }
    };

    if joined {
        let _ = to_host.send(FromGuest::Left { id });
    }
    if let Err(err) = peer.close().await {
        warn!(error = %err, "failed to close guest peer");
    }
    result
}

#[cfg(test)]
mod tests {
    use moonlight_common::stream::control::KeyAction;

    use super::*;

    fn room() -> Room {
        let (to_host, from_guests) = mpsc::unbounded_channel();
        Room {
            key: (u32::MAX, u32::MAX),
            to_host,
            from_guests,
            guests: HashMap::new(),
            host_pads: ActiveGamepads::empty(),
            refreshed: None,
        }
    }

    fn join(room: &mut Room, id: u32) -> mpsc::Receiver<ToGuest> {
        let (media, receiver) = mpsc::channel(4);
        room.handle(FromGuest::Joined {
            id,
            media,
            places: MAX_GUESTS,
            friend: String::new(),
        });
        receiver
    }

    fn pads(numbers: &[u8]) -> ActiveGamepads {
        numbers
            .iter()
            .filter_map(|number| ActiveGamepads::from_id(*number))
            .fold(ActiveGamepads::empty(), |all, pad| all | pad)
    }

    fn state(number: i16, mask: &[u8]) -> ControlPacket {
        ControlPacket::controller_state(
            pads(mask),
            number,
            ControllerButtons::empty(),
            0.0,
            0.0,
            0.0,
            0.0,
            0.0,
            0.0,
        )
    }

    fn mask_of(packet: &ControlPacket) -> ActiveGamepads {
        match packet {
            ControlPacket::ControllerState {
                active_gamepad_mask,
                ..
            } => *active_gamepad_mask,
            _ => panic!("not a controller state"),
        }
    }

    #[test]
    fn each_new_connection_starts_on_the_next_port() {
        let first: Vec<u16> = port_order(40000, 40002, 0).collect();
        let second: Vec<u16> = port_order(40000, 40002, 1).collect();
        let wrapped: Vec<u16> = port_order(40000, 40002, 3).collect();
        assert_eq!(first, vec![40000, 40001, 40002]);
        assert_eq!(second, vec![40001, 40002, 40000]);
        assert_eq!(wrapped, first);
    }

    #[test]
    fn a_guest_can_only_move_guest_controllers() {
        assert!(guest_may_send(&state(4, &[4])));
        assert!(guest_may_send(&state(15, &[15])));
        assert!(!guest_may_send(&state(0, &[0])));
        assert!(!guest_may_send(&state(16, &[4])));
        assert!(!guest_may_send(&ControlPacket::Keyboard {
            action: KeyAction::Down,
            flags: moonlight_common::stream::control::KeyFlags::empty(),
            key_code: moonlight_common::stream::control::KeyCode::VK_LWIN,
            modifiers: moonlight_common::stream::control::KeyModifiers::empty(),
            zero: 0,
        }));
    }

    #[test]
    fn everybody_sends_the_combined_list_of_controllers() {
        let mut room = room();
        let _guest = join(&mut room, 1);
        let mut host = state(0, &[0]);
        room.host_input(&mut host);
        assert_eq!(mask_of(&host), pads(&[0]));

        let (packets, _) = room.handle(FromGuest::Input {
            id: 1,
            packet: state(4, &[4]),
        });
        assert_eq!(mask_of(&packets[0]), pads(&[0, 4]));

        let mut host = state(0, &[0]);
        room.host_input(&mut host);
        assert_eq!(mask_of(&host), pads(&[0, 4]));
    }

    #[test]
    fn leaving_unplugs_only_that_guests_controllers() {
        let mut room = room();
        let _guest = join(&mut room, 1);
        let mut host = state(0, &[0]);
        room.host_input(&mut host);
        room.handle(FromGuest::Input {
            id: 1,
            packet: state(4, &[4]),
        });

        let (packets, _) = room.handle(FromGuest::Left { id: 1 });
        assert_eq!(packets.len(), 1);
        assert_eq!(mask_of(&packets[0]), pads(&[0]));
    }

    #[test]
    fn input_from_someone_who_has_not_joined_is_ignored() {
        let (packets, _) = room().handle(FromGuest::Input {
            id: 9,
            packet: state(4, &[4]),
        });
        assert!(packets.is_empty());
    }

    #[test]
    fn a_new_guest_asks_for_a_key_frame_and_extra_guests_are_refused() {
        let mut room = room();
        let mut kept = Vec::new();
        for id in 0..MAX_GUESTS as u32 {
            let (media, receiver) = mpsc::channel(1);
            kept.push(receiver);
            assert!(
                room.handle(FromGuest::Joined {
                    id,
                    media,
                    places: MAX_GUESTS,
                    friend: String::new()
                })
                .1
            );
        }
        let (media, _receiver) = mpsc::channel(1);
        assert!(
            !room
                .handle(FromGuest::Joined {
                    id: 99,
                    media,
                    places: MAX_GUESTS,
                    friend: String::new()
                })
                .1
        );
    }

    fn send(room: &mut Room, id: u32, packet: ControlPacket) -> Vec<ControlPacket> {
        room.handle(FromGuest::Input { id, packet }).0
    }

    fn number_of(packet: &ControlPacket) -> i16 {
        match packet {
            ControlPacket::ControllerState {
                controller_number, ..
            } => *controller_number,
            _ => panic!("not a controller state"),
        }
    }

    #[test]
    fn three_friends_who_all_say_four_get_their_own_controllers() {
        let mut room = room();
        let _one = join(&mut room, 1);
        let _two = join(&mut room, 2);
        let _three = join(&mut room, 3);
        let mut host = state(0, &[0]);
        room.host_input(&mut host);

        let numbers: Vec<i16> = [1, 2, 3]
            .into_iter()
            .map(|id| number_of(&send(&mut room, id, state(4, &[4]))[0]))
            .collect();

        assert_eq!(numbers, vec![4, 5, 6]);
        let again = send(&mut room, 2, state(4, &[4]));
        assert_eq!(number_of(&again[0]), 5);
        assert_eq!(mask_of(&again[0]), pads(&[0, 4, 5, 6]));
    }

    #[test]
    fn a_number_freed_by_one_friend_is_used_again() {
        let mut room = room();
        let _one = join(&mut room, 1);
        let _two = join(&mut room, 2);
        send(&mut room, 1, state(4, &[4]));
        send(&mut room, 2, state(4, &[4]));

        let removed = send(&mut room, 1, state(4, &[]));
        assert_eq!(number_of(&removed[0]), 4);
        assert_eq!(mask_of(&removed[0]), pads(&[5]));

        let _three = join(&mut room, 3);
        assert_eq!(number_of(&send(&mut room, 3, state(4, &[4]))[0]), 4);
    }

    #[test]
    fn vibration_reaches_the_second_friend_with_their_own_number() {
        let mut room = room();
        let mut one = join(&mut room, 1);
        let mut two = join(&mut room, 2);
        send(&mut room, 1, state(4, &[4]));
        send(&mut room, 2, state(4, &[4]));

        room.server_packet(&ControlPacket::ControllerRumbleData {
            unused: 0,
            controller_number: 5,
            low_frequency: 1,
            high_frequency: 1,
        });

        assert!(one.try_recv().is_err());
        assert!(matches!(
            two.try_recv(),
            Ok(ToGuest::Control(ControlPacket::ControllerRumbleData {
                controller_number: 4,
                ..
            }))
        ));
    }

    fn enter(room: &mut Room, id: u32, places: usize) -> (bool, mpsc::Receiver<ToGuest>) {
        let (media, receiver) = mpsc::channel(4);
        let joined = room
            .handle(FromGuest::Joined {
                id,
                media,
                places,
                friend: format!("friend-{id}"),
            })
            .1;
        (joined, receiver)
    }

    #[test]
    fn a_two_player_game_takes_one_friend() {
        let mut room = room();
        let (first, _one) = enter(&mut room, 1, 1);
        let (second, _two) = enter(&mut room, 2, 1);
        assert!(first);
        assert!(!second);
    }

    #[test]
    fn a_dropped_friend_lets_go_of_the_buttons_but_keeps_the_controller() {
        let mut room = room();
        let _one = join(&mut room, 1);
        send(&mut room, 1, state(4, &[4]));

        let packets = room.handle(FromGuest::Stalled { id: 1 }).0;

        assert_eq!(packets.len(), 1);
        assert_eq!(number_of(&packets[0]), 4);
        assert_eq!(mask_of(&packets[0]), pads(&[4]));
    }

    #[test]
    fn a_friend_who_reloads_takes_over_their_dropped_place() {
        let mut room = room();
        let (_, _one) = enter(&mut room, 1, 1);
        send(&mut room, 1, state(4, &[4]));
        room.handle(FromGuest::Stalled { id: 1 });

        let (joined, _two) = enter(&mut room, 2, 1);

        assert!(joined);
        assert_eq!(number_of(&send(&mut room, 2, state(4, &[4]))[0]), 4);
    }

    #[test]
    fn there_are_never_more_than_four_controllers() {
        let mut room = room();
        let _one = join(&mut room, 1);
        let _two = join(&mut room, 2);
        for number in 0..3 {
            room.host_input(&mut state(number, &[0, 1, 2]));
        }

        assert_eq!(send(&mut room, 1, state(4, &[4])).len(), 1);
        assert!(send(&mut room, 2, state(4, &[4])).is_empty());
    }

    #[test]
    fn removing_friends_drops_all_of_them() {
        let mut room = room();
        let mut one = join(&mut room, 1);
        let _two = join(&mut room, 2);
        send(&mut room, 1, state(4, &[4]));
        send(&mut room, 2, state(4, &[4]));

        let packets = room.handle(FromGuest::Kick { friend: None }).0;

        assert_eq!(packets.len(), 2);
        assert!(matches!(
            one.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn removing_one_friend_leaves_the_others() {
        let mut room = room();
        let (_, mut one) = enter(&mut room, 1, 3);
        let (_, mut two) = enter(&mut room, 2, 3);
        send(&mut room, 1, state(4, &[4]));
        send(&mut room, 2, state(4, &[4]));

        let packets = room
            .handle(FromGuest::Kick {
                friend: Some("friend-1".into()),
            })
            .0;

        assert_eq!(packets.len(), 1);
        assert!(matches!(
            one.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        assert!(matches!(
            two.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn a_weak_friend_cannot_ask_for_new_pictures_all_the_time() {
        let mut room = room();
        assert!(room.handle(FromGuest::NeedIdr).1);
        assert!(!room.handle(FromGuest::NeedIdr).1);
    }

    #[test]
    fn vibration_goes_to_the_owner_of_the_controller() {
        let mut room = room();
        let mut guest = join(&mut room, 1);
        send(&mut room, 1, state(4, &[4]));
        let rumble = |controller_number| ControlPacket::ControllerRumbleData {
            unused: 0,
            controller_number,
            low_frequency: 1,
            high_frequency: 1,
        };
        assert!(room.server_packet(&rumble(0)));
        assert!(guest.try_recv().is_err());
        assert!(!room.server_packet(&rumble(4)));
        assert!(matches!(guest.try_recv(), Ok(ToGuest::Control(_))));
    }
}
