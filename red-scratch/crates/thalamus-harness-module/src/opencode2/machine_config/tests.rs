use super::*;

#[test]
fn absent_machine_configuration_allows_launch() {
    let root = tempfile::tempdir().unwrap();
    assert_eq!(Paths::under(root.path()).present().unwrap(), None);
}

#[test]
fn empty_system_directory_allows_launch_but_an_entry_names_the_directory() {
    let root = tempfile::tempdir().unwrap();
    let paths = Paths::under(root.path());
    fs::create_dir(&paths.system).unwrap();
    assert_eq!(paths.present().unwrap(), None);
    fs::write(paths.system.join("unrecognized-name"), b"not parsed").unwrap();
    assert_eq!(paths.present().unwrap(), Some(paths.system.as_path()));
}

#[test]
fn macos_managed_preferences_name_the_user_plist_before_the_machine_plist() {
    let root = tempfile::tempdir().unwrap();
    let paths = Paths::under(root.path());
    let [user, machine] = paths.preferences.as_slice() else {
        panic!("expected user and machine preferences paths");
    };
    assert_eq!(
        user,
        &root
            .path()
            .join("Managed Preferences/test-user/ai.opencode.managed.plist")
    );
    assert_eq!(
        machine,
        &root
            .path()
            .join("Managed Preferences/ai.opencode.managed.plist")
    );
    fs::create_dir_all(user.parent().unwrap()).unwrap();
    fs::write(machine, b"not parsed").unwrap();
    assert_eq!(paths.present().unwrap(), Some(machine.as_path()));
    fs::write(user, b"not parsed").unwrap();
    assert_eq!(paths.present().unwrap(), Some(user.as_path()));
}

#[test]
fn windows_config_follows_the_windows_drive_not_the_windows_subdirectory() {
    assert_eq!(
        windows_system_path(r"D:\OS\Windows"),
        Some(PathBuf::from(r"D:\ProgramData\opencode"))
    );
    assert_eq!(
        windows_system_path(r"C:\Windows"),
        Some(PathBuf::from(r"C:\ProgramData\opencode"))
    );
    assert_eq!(windows_system_path(r"C:Windows"), None);
}
