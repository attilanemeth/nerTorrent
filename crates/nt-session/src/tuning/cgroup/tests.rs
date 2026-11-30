use super::*;

const MOUNTINFO: &str = "32 21 0:28 / /sys/fs/cgroup ro,nosuid,nodev,noexec - cgroup2 cgroup rw\n";
const HOST: MachineInfo = MachineInfo {
    cores: 12,
    ram_bytes: Some(7836 * super::super::MIB),
    fd_limit: Some(1024),
};

/// Run the probe against an in-memory file tree. A file implies its parent directories exist.
fn detect(cgroup: &str, mountinfo: &str, files: &[(&str, &str)]) -> MachineInfo {
    constrain(
        HOST,
        |path| match path.to_str()? {
            "/proc/self/cgroup" => Some(cgroup.to_owned()),
            "/proc/self/mountinfo" => Some(mountinfo.to_owned()),
            _ => files
                .iter()
                .find(|(file, _)| path == Path::new(file))
                .map(|(_, value)| (*value).to_owned()),
        },
        |dir| {
            files
                .iter()
                .any(|(file, _)| Path::new(file).starts_with(dir))
        },
    )
}

#[test]
fn docker_private_and_host_namespaces() {
    for (membership, dir) in [
        ("0::/\n", "/sys/fs/cgroup"),
        ("0::/docker/<id>\n", "/sys/fs/cgroup/docker/<id>"),
    ] {
        let memory = format!("{dir}/memory.max");
        let cpu = format!("{dir}/cpu.max");
        let files = [
            (memory.as_str(), "4294967296\n"),
            (cpu.as_str(), "400000 100000\n"),
        ];
        for mountinfo in [MOUNTINFO, ""] {
            let machine = detect(membership, mountinfo, &files);
            assert_eq!(
                machine,
                MachineInfo {
                    cores: 4,
                    ram_bytes: Some(4294967296),
                    ..HOST
                }
            );
        }
    }
}

#[test]
fn nested_limits_stop_at_the_bind_mount() {
    let mountinfo = "9 2 0:1 / /v1 rw - cgroup memory rw\n10 2 0:2 /docker /cg\\040mount rw shared:4 - cgroup2 none rw\n";
    let files = [
        ("/cg mount/x/child/memory.max", "4294967296"),
        ("/cg mount/x/child/cpu.max", "400000 100000"),
        ("/cg mount/x/memory.high", "2147483648"),
        ("/cg mount/x/cpu.max", "150000 100000"),
        ("/cg mount/memory.max", "3221225472"),
        ("/cg mount/memory.high", "max"),
        ("/cg mount/cpu.max", "max 100000"),
        ("/cg mount/sibling/memory.max", "1"),
        ("/memory.max", "1"),
        ("/cpu.max", "1 1"),
    ];
    let machine = detect(
        "12:memory:/docker/y\n0::/docker/x/child\n",
        mountinfo,
        &files,
    );
    assert_eq!(
        machine,
        MachineInfo {
            cores: 2,
            ram_bytes: Some(2147483648),
            ..HOST
        }
    );
}

#[test]
fn multiple_mounts_prefer_the_one_exposing_more_ancestors() {
    let mountinfo = "10 2 0:2 /docker/x /narrow rw - cgroup2 none rw\n\
                     11 2 0:2 / /broad rw - cgroup2 none rw\n";
    let files = [
        ("/narrow/cpu.max", "400000 100000"),
        ("/broad/docker/x/cpu.max", "400000 100000"),
        ("/broad/docker/cpu.max", "200000 100000"),
    ];
    assert_eq!(detect("0::/docker/x", mountinfo, &files).cores, 2);
}

#[test]
fn namespace_relative_membership_under_a_subtree_mount() {
    let mountinfo = "10 2 0:2 /docker/x /limits rw - cgroup2 none rw";
    let files = [
        ("/limits/cpu.max", "400000 100000"),
        ("/limits/worker/cpu.max", "50000 100000"),
    ];
    assert_eq!(detect("0::/", mountinfo, &files).cores, 4);
    assert_eq!(detect("0::/worker", mountinfo, &files).cores, 1);
}

#[test]
fn missing_leaf_uses_mount_root_and_skips_partial_path() {
    let files = [
        ("/sys/fs/cgroup/docker/memory.max", "1"),
        ("/sys/fs/cgroup/memory.high", "4294967296"),
        ("/sys/fs/cgroup/cpu.max", "50000 100000"),
    ];
    for membership in ["0::/docker/x", "0::/../../outside"] {
        let machine = detect(membership, MOUNTINFO, &files);
        assert_eq!(
            machine,
            MachineInfo {
                cores: 1,
                ram_bytes: Some(4294967296),
                ..HOST
            }
        );
    }
}

#[test]
fn malformed_missing_and_unlimited_values_leave_other_limits_in_effect() {
    let files = [
        ("/sys/fs/cgroup/x/memory.max", "max"),
        ("/sys/fs/cgroup/x/memory.high", "garbage"),
        ("/sys/fs/cgroup/x/cpu.max", "1 0"),
        ("/sys/fs/cgroup/memory.max", "4294967296"),
        ("/sys/fs/cgroup/cpu.max", "max 100000"),
    ];
    assert_eq!(
        detect("0::/x", MOUNTINFO, &files),
        MachineInfo {
            ram_bytes: Some(4294967296),
            ..HOST
        }
    );
    for membership in ["12:memory:/docker/x", "", "noise", "0::relative"] {
        assert_eq!(detect(membership, MOUNTINFO, &files), HOST);
    }
    assert_eq!(detect("0::/x", MOUNTINFO, &[]), HOST);
}

#[test]
fn huge_limits_respect_host_capacity() {
    let files = [
        ("/sys/fs/cgroup/memory.max", "18446744073709551615"),
        ("/sys/fs/cgroup/memory.high", "18446744073709551616"),
        ("/sys/fs/cgroup/cpu.max", "18446744073709551615 1"),
    ];
    assert_eq!(detect("0::/", MOUNTINFO, &files), HOST);
    assert_eq!(
        cpu_limit("18446744073709551615 18446744073709551614"),
        Some(2)
    );
    for value in [
        "max 100000",
        "1",
        "1 0",
        "1 2 3",
        "-1 2",
        "18446744073709551616 1",
    ] {
        assert_eq!(cpu_limit(value), None);
    }
}

proptest::proptest! {
    #[test]
    fn arbitrary_proc_and_controller_text_never_panics(text in "(?s:.*)") {
        let _ = membership(&text);
        let _ = mount_paths(&text);
        let _ = cpu_limit(&text);
        let _ = detect(&format!("0::/{text}"), &format!("1 2 0:3 / /{text} rw - cgroup2 none rw"), &[]);
        let machine = detect("0::/", MOUNTINFO, &[
            ("/sys/fs/cgroup/memory.max", &text),
            ("/sys/fs/cgroup/memory.high", &text),
            ("/sys/fs/cgroup/cpu.max", &text),
        ]);
        proptest::prop_assert!((1..=HOST.cores).contains(&machine.cores));
        proptest::prop_assert!(machine.ram_bytes <= HOST.ram_bytes);
    }
}
