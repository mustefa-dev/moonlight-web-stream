use std::{
    collections::HashMap,
    future::pending,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use bytes::Bytes;
use moonlight_common::stream::{
    audio::{AudioFrame, OpusMultistreamConfig},
    control::{ActiveGamepads, ControllerButtons},
    proto::{control::packet::ControlPacket, video::frame::OwnedVideoFrame},
    video::VideoSetup,
};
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
    app::AppError,
};

pub const JOIN_HEADER: &str = "x-cg-join";
const FIRST_GUEST_PAD: u8 = 4;
const MAX_GUESTS: usize = 3;
const GUEST_QUEUE: usize = 256;

pub enum ToGuest {
    Video(Arc<OwnedVideoFrame>),
    Audio(AudioFrame<Bytes>),
    Control(ControlPacket),
}

pub enum FromGuest {
    Joined {
        id: u32,
        media: mpsc::Sender<ToGuest>,
    },
    Input {
        id: u32,
        packet: ControlPacket,
    },
    NeedIdr,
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
}

pub struct Room {
    key: (u32, u32),
    to_host: mpsc::UnboundedSender<FromGuest>,
    pub from_guests: mpsc::UnboundedReceiver<FromGuest>,
    guests: HashMap<u32, Guest>,
    host_pads: ActiveGamepads,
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
            FromGuest::Joined { id, media } => {
                if self.guests.len() >= MAX_GUESTS {
                    warn!(guest = id, "too many guests");
                    return (Vec::new(), false);
                }
                info!(guest = id, "guest joined the stream");
                self.guests.insert(
                    id,
                    Guest {
                        media,
                        pads: ActiveGamepads::empty(),
                    },
                );
                (Vec::new(), true)
            }
            FromGuest::Input { id, mut packet } => {
                let Some(guest) = self.guests.get_mut(&id) else {
                    return (Vec::new(), false);
                };
                if !guest_may_send(&packet) {
                    return (Vec::new(), false);
                }
                track_pads(&mut guest.pads, &packet);
                set_mask(&mut packet, self.all_pads());
                (vec![packet], false)
            }
            FromGuest::NeedIdr => (Vec::new(), true),
            FromGuest::Left { id } => {
                let Some(guest) = self.guests.remove(&id) else {
                    return (Vec::new(), false);
                };
                info!(guest = id, "guest left the stream");
                (self.release(guest.pads), false)
            }
        }
    }

    fn release(&self, pads: ActiveGamepads) -> Vec<ControlPacket> {
        let remaining = self.all_pads();
        (0..16u8)
            .filter(|number| ActiveGamepads::from_id(*number).is_some_and(|pad| pads.contains(pad)))
            .map(|number| {
                ControlPacket::controller_state(
                    remaining,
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
        lost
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
        let (for_host, for_guests) = match packet {
            ControlPacket::ControllerRumbleData {
                controller_number, ..
            }
            | ControlPacket::ControllerRumbleTriggers {
                controller_number, ..
            } => {
                let guest = *controller_number >= FIRST_GUEST_PAD as u16;
                (!guest, guest)
            }
            ControlPacket::HdrMode { .. } | ControlPacket::ServerTermination { .. } => (true, true),
            _ => (true, false),
        };
        if for_guests {
            for guest in self.guests.values() {
                let _ = guest.media.try_send(ToGuest::Control(packet.clone()));
            }
        }
        for_host
    }
}

fn guest_may_send(packet: &ControlPacket) -> bool {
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
        } => (FIRST_GUEST_PAD..16).contains(controller_number),
        ControlPacket::ControllerState {
            controller_number, ..
        } => (FIRST_GUEST_PAD as i16..16).contains(controller_number),
        _ => false,
    }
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

#[allow(clippy::too_many_arguments)]
pub async fn guest_loop(
    id: u32,
    to_host: mpsc::UnboundedSender<FromGuest>,
    peer: Arc<dyn PeerConnection>,
    mut audio_channel: AudioChannel,
    mut video_channel: VideoChannel,
    mut control_channel: ControlChannel,
    mut on_data_channel: mpsc::UnboundedReceiver<Arc<dyn DataChannel>>,
    handler: Arc<WebRtcHandler>,
) -> Result<(), AppError> {
    let (media_sender, mut media) = mpsc::channel(GUEST_QUEUE);
    let mut joined = false;
    let mut media_sender = Some(media_sender);
    let mut tick = interval(Duration::from_secs(1));

    let result = loop {
        let peer_state = { *handler.peer_state.lock().expect("lock peer state") };
        match peer_state {
            RTCPeerConnectionState::Connected => {
                if !joined && let Some(media) = media_sender.take() {
                    joined = true;
                    if to_host.send(FromGuest::Joined { id, media }).is_err() {
                        break Ok(());
                    }
                }
            }
            RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed => break Ok(()),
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
        }
    }

    fn join(room: &mut Room, id: u32) -> mpsc::Receiver<ToGuest> {
        let (media, receiver) = mpsc::channel(4);
        room.handle(FromGuest::Joined { id, media });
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
            assert!(room.handle(FromGuest::Joined { id, media }).1);
        }
        let (media, _receiver) = mpsc::channel(1);
        assert!(!room.handle(FromGuest::Joined { id: 99, media }).1);
    }

    #[test]
    fn vibration_goes_to_the_owner_of_the_controller() {
        let mut room = room();
        let mut guest = join(&mut room, 1);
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
