use super::*;

#[test]
fn public_filter_matches_tracker_address_policy() {
    for ip in [
        "0.0.0.0",
        "10.0.0.1",
        "100.64.0.1",
        "127.0.0.1",
        "169.254.169.254",
        "172.16.0.1",
        "192.168.0.1",
        "224.0.0.1",
        "::",
        "::1",
        "fc00::1",
        "fe80::1",
        "ff02::1",
        "::ffff:127.0.0.1",
        "64:ff9b::a00:1",
        "64:ff9b:1::808:808",
    ] {
        assert!(
            !AddressFilter::default().allows(ip.parse().unwrap()),
            "{ip}"
        );
    }
    for ip in [
        "8.8.8.8",
        "2606:4700::1111",
        "::ffff:8.8.8.8",
        "64:ff9b::808:808",
    ] {
        assert!(AddressFilter::default().allows(ip.parse().unwrap()), "{ip}");
    }
}

#[tokio::test]
async fn dns_answers_are_filtered_before_being_returned_to_the_connector() {
    let private: SocketAddr = "192.168.0.2:0".parse().unwrap();
    let public: SocketAddr = "[2606:4700::1111]:0".parse().unwrap();
    let other_private: SocketAddr = "[64:ff9b::a00:1]:0".parse().unwrap();
    let resolver = FilteredResolver::public();
    let err = resolver
        .resolve_with("lan.test".parse().unwrap(), move |host| {
            assert_eq!(host, "lan.test");
            Ok([private].into_iter())
        })
        .await
        .err()
        .unwrap();
    assert!(err.is::<NoPermittedAddress>());

    let lookup = move |host: &str| {
        assert_eq!(host, "mixed.test");
        Ok([private, public, other_private].into_iter())
    };
    assert_eq!(
        resolver
            .resolve_with("mixed.test".parse().unwrap(), lookup)
            .await
            .unwrap()
            .collect::<Vec<_>>(),
        [public]
    );
    assert_eq!(
        resolver
            .with_filter(AddressFilter::AllowIp(private.ip()))
            .resolve_with("mixed.test".parse().unwrap(), lookup)
            .await
            .unwrap()
            .collect::<Vec<_>>(),
        [private, public]
    );
}

#[test]
fn public_or_unknown_redirect_peer_restricts_all_remaining_hops() {
    let local: SocketAddr = "127.0.0.1:80".parse().unwrap();
    let filter = AddressFilter::AllowIp(local.ip());
    let url = Url::parse("http://127.0.0.1/a.bin").unwrap();
    assert!(
        filter
            .after_redirect(Some(local))
            .check_literal(&url)
            .is_ok()
    );

    for peer in [Some("[64:ff9b::808:808]:80".parse().unwrap()), None] {
        let next = filter.after_redirect(peer).after_redirect(Some(local));
        assert!(matches!(
            next.check_literal(&url),
            Err(FetchError::AddressBlocked)
        ));
        assert!(permitted_addresses(next, [local].into_iter()).is_empty());
    }
}

#[test]
fn allow_local_checks_literal_targets_against_the_connected_peer() {
    let filter = AddressFilter::AllowLocal;
    for (peer, public_origin) in [
        ("127.0.0.1:80", false),
        ("10.0.0.1:80", false),
        ("169.254.0.1:80", false),
        ("[fd00::1]:80", false),
        ("[fe80::1]:80", false),
        ("8.8.8.8:80", true),
        ("[64:ff9b::808:808]:80", true),
    ] {
        let next = filter.after_redirect(Some(peer.parse().unwrap()));
        assert!(
            next.check_literal(&Url::parse("http://1.1.1.1/a").unwrap())
                .is_ok()
        );
        for host in [
            "127.0.0.1",
            "192.168.0.1",
            "169.254.0.1",
            "[::1]",
            "[fd00::1]",
            "[fe80::1]",
            "[::ffff:127.0.0.1]",
            "[64:ff9b::a00:1]",
        ] {
            let url = Url::parse(&format!("http://{host}/a")).unwrap();
            let result = next.check_literal(&url);
            if public_origin {
                assert!(
                    matches!(result, Err(FetchError::AddressBlocked)),
                    "{peer} → {host}"
                );
            } else {
                assert!(result.is_ok(), "{peer} → {host}");
            }
        }
    }
}

#[test]
fn allow_local_rejects_other_special_use_addresses() {
    for ip in [
        "0.0.0.0",
        "100.64.0.1",
        "192.0.2.1",
        "224.0.0.1",
        "::",
        "ff02::1",
    ] {
        assert!(
            !AddressFilter::AllowLocal.allows(ip.parse().unwrap()),
            "{ip}"
        );
    }
}

#[test]
fn allow_local_does_not_restore_permissions_after_a_public_or_unknown_hop() {
    let local = Some("127.0.0.1:80".parse().unwrap());
    let public = Some("8.8.8.8:80".parse().unwrap());
    for peer in [public, None] {
        let next = AddressFilter::AllowLocal
            .after_redirect(local)
            .after_redirect(peer);
        assert_eq!(next, AddressFilter::PublicOnly);
        assert_eq!(next.after_redirect(local), AddressFilter::PublicOnly);
    }
}

#[tokio::test]
async fn allow_local_uses_the_connected_peer_to_filter_dns_answers_for_redirects() {
    let base = FilteredResolver::public();
    let local = Some("127.0.0.1:80".parse().unwrap());
    let public = Some("8.8.8.8:80".parse().unwrap());
    let private: SocketAddr = "192.168.0.2:0".parse().unwrap();
    let lookup = move |host: &str| {
        assert_eq!(host, "redirect.test");
        Ok([private].into_iter())
    };
    let target = Url::parse("http://redirect.test/a").unwrap();
    let name = || target.host_str().unwrap().parse().unwrap();

    let filter = AddressFilter::AllowLocal.after_redirect(local);
    assert!(filter.check_literal(&target).is_ok());
    assert_eq!(
        base.with_filter(filter)
            .resolve_with(name(), lookup)
            .await
            .unwrap()
            .collect::<Vec<_>>(),
        [private]
    );

    let filter = AddressFilter::AllowLocal.after_redirect(public);
    assert!(filter.check_literal(&target).is_ok());
    let error = base
        .with_filter(filter)
        .resolve_with(name(), lookup)
        .await
        .err()
        .unwrap();
    assert!(error.is::<NoPermittedAddress>());
}
