use moonlight_common::stream::control::{KeyAction, KeyCode, KeyModifiers};

pub const GUARD_HEADER: &str = "x-cg-guard";

#[derive(Default)]
pub struct KeyGuard {
    on: bool,
    alt: bool,
    control: bool,
}

impl KeyGuard {
    pub fn new(on: bool) -> Self {
        Self {
            on,
            ..Self::default()
        }
    }

    pub fn allows(&mut self, key: KeyCode, action: KeyAction, modifiers: KeyModifiers) -> bool {
        let down = action == KeyAction::Down;
        if matches!(
            key,
            KeyCode::VK_MENU | KeyCode::VK_LMENU | KeyCode::VK_RMENU
        ) {
            self.alt = down;
        }
        if matches!(
            key,
            KeyCode::VK_CONTROL | KeyCode::VK_LCONTROL | KeyCode::VK_RCONTROL
        ) {
            self.control = down;
        }
        if !self.on {
            return true;
        }
        if matches!(key, KeyCode::VK_LWIN | KeyCode::VK_RWIN) {
            return false;
        }
        let held = self.alt
            || self.control
            || modifiers.intersects(KeyModifiers::ALT | KeyModifiers::CTRL);
        !(down && held && matches!(key, KeyCode::VK_TAB | KeyCode::VK_ESCAPE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn press(guard: &mut KeyGuard, key: KeyCode) -> bool {
        guard.allows(key, KeyAction::Down, KeyModifiers::empty())
    }

    #[test]
    fn a_player_cannot_leave_the_game_with_windows_shortcuts() {
        let mut guard = KeyGuard::new(true);
        assert!(!press(&mut guard, KeyCode::VK_LWIN));
        assert!(press(&mut guard, KeyCode::VK_TAB));
        assert!(press(&mut guard, KeyCode::VK_ESCAPE));
        assert!(press(&mut guard, KeyCode::VK_LMENU));
        assert!(!press(&mut guard, KeyCode::VK_TAB));
        assert!(!press(&mut guard, KeyCode::VK_ESCAPE));
        guard.allows(KeyCode::VK_LMENU, KeyAction::Up, KeyModifiers::empty());
        assert!(press(&mut guard, KeyCode::VK_TAB));
        assert!(!guard.allows(KeyCode::VK_ESCAPE, KeyAction::Down, KeyModifiers::CTRL));
    }

    #[test]
    fn the_owner_keeps_every_key() {
        let mut guard = KeyGuard::new(false);
        assert!(press(&mut guard, KeyCode::VK_LWIN));
        press(&mut guard, KeyCode::VK_LMENU);
        assert!(press(&mut guard, KeyCode::VK_TAB));
    }
}
