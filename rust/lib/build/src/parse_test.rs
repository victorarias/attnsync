use crate::parse::{VersionParts, parse_version};

#[allow(clippy::too_many_arguments)]
fn parts(
    version: &str,
    tag: &str,
    commit: &str,
    codename: &str,
    runtime: &str,
    goos: &str,
    goarch: &str,
    builder: &str,
    extra: &[&str],
) -> VersionParts {
    VersionParts {
        version: version.into(),
        tag: tag.into(),
        commit: commit.into(),
        codename: codename.into(),
        runtime: runtime.into(),
        goos: goos.into(),
        goarch: goarch.into(),
        builder: builder.into(),
        extra: extra.iter().map(|s| s.to_string()).collect(),
    }
}

#[test]
fn test_parse_version() {
    let cases = [
        (
            r#"syncthing v1.1.4-rc.1+30-g6aaae618-dirty-crashrep "Erbium Earthworm" (go1.12.5 darwin-amd64) jb@kvin.kastelo.net 2019-05-23 16:08:14 UTC"#,
            parts(
                "v1.1.4-rc.1+30-g6aaae618-dirty-crashrep",
                "v1.1.4-rc.1",
                "6aaae618",
                "Erbium Earthworm",
                "go1.12.5",
                "darwin",
                "amd64",
                "jb@kvin.kastelo.net",
                &[],
            ),
        ),
        (
            r#"syncthing v1.1.4-rc.1+30-g6aaae618-dirty-crashrep "Erbium Earthworm" (go1.12.5 darwin-amd64) jb@kvin.kastelo.net 2019-05-23 16:08:14 UTC [foo, bar]"#,
            parts(
                "v1.1.4-rc.1+30-g6aaae618-dirty-crashrep",
                "v1.1.4-rc.1",
                "6aaae618",
                "Erbium Earthworm",
                "go1.12.5",
                "darwin",
                "amd64",
                "jb@kvin.kastelo.net",
                &["foo", "bar"],
            ),
        ),
        (
            r#"syncthing v1.23.7-dev.26.gdf7b56ae-stversionextra "Fermium Flea" (go1.20.5 darwin-arm64) jb@ok.kastelo.net 2023-07-12 06:55:26 UTC [Some Wrapper, purego, stnoupgrade]"#,
            parts(
                "v1.23.7-dev.26.gdf7b56ae-stversionextra",
                "v1.23.7-dev",
                "df7b56ae",
                "Fermium Flea",
                "go1.20.5",
                "darwin",
                "arm64",
                "jb@ok.kastelo.net",
                &["Some Wrapper", "purego", "stnoupgrade"],
            ),
        ),
        (
            r#"2026-05-18 14:53:32 INF syncthing v2.0.3 "Hafnium Hornet" (go1.25.0 darwin-amd64) builder@github.syncthing.net 2025-08-22 07:00:05 UTC [stnoupgrade] (log.pkg=main)"#,
            parts(
                "v2.0.3",
                "v2.0.3",
                "",
                "Hafnium Hornet",
                "go1.25.0",
                "darwin",
                "amd64",
                "builder@github.syncthing.net",
                &["stnoupgrade"],
            ),
        ),
    ];

    for (long_version, parsed) in cases {
        let v = match parse_version(long_version) {
            Ok(v) => v,
            Err(err) => panic!("{long_version}\nerror: {err}"),
        };
        assert_eq!(v, parsed, "{long_version}");
    }
}
