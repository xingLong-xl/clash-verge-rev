use super::subscription::SUBSCRIPTION_UPDATE_LOCK;
use crate::{
    config::{
        Config, download_subscription, prepare_versioned_refresh,
        profiles::{self, PROFILE_WRITE_LOCK, RemoteProfileSnapshot},
        subscription_source,
    },
    core::{
        CoreManager,
        notify::{Refresh, announce},
        validate::CoreConfigValidator,
    },
    utils::{
        dirs, help,
        network::{NetworkManager, ProxyType},
    },
};
use anyhow::{Context as _, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use clash_verge_subscription::is_allowed_subscription_url;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tauri::Url;

#[derive(Deserialize)]
struct RevisionResponse {
    version: u64,
}

#[derive(Deserialize, Serialize)]
struct RevisionReceipt {
    version: u64,
    source: std::string::String,
    file: std::string::String,
}

impl RevisionReceipt {
    fn matches(&self, version: u64, source: &str, target: &RemoteProfileSnapshot) -> bool {
        self.version == version && self.source == source && target.file.as_deref() == Some(self.file.as_str())
    }
}

fn version_endpoint(target: &RemoteProfileSnapshot) -> Result<Option<Url>> {
    let Some(options) = target.options.as_ref() else {
        return Ok(None);
    };
    if !options.allow_auto_update.unwrap_or(true) {
        return Ok(None);
    }
    let Some(value) = options
        .version_url
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    let mut url = Url::parse(value).context("Invalid version endpoint")?;
    ensure!(
        is_allowed_subscription_url(&url),
        "Version endpoint must use HTTP or HTTPS"
    );
    url.set_fragment(None);
    Ok(Some(url))
}

fn source_key(target: &RemoteProfileSnapshot, version_url: &Url) -> std::string::String {
    let mut digest = Sha256::new();
    digest.update(target.url.as_bytes());
    digest.update([0]);
    digest.update(version_url.as_str().as_bytes());
    URL_SAFE_NO_PAD.encode(digest.finalize())
}

async fn fetch_revision(url: &Url, allowed: fn(&Url) -> bool) -> Result<u64> {
    let response = NetworkManager::new()
        .get_guarded(url, ProxyType::None, 10, None, allowed, false)
        .await
        .context("Version request failed")?;
    ensure!(
        response.status().is_success(),
        "Version request returned HTTP {}",
        response.status()
    );
    let revision: RevisionResponse = serde_json::from_str(response.text()).context("Invalid version response")?;
    Ok(revision.version)
}

pub(crate) async fn check_profile_version(uid: &str) -> Result<()> {
    let _update = SUBSCRIPTION_UPDATE_LOCK.lock().await;
    let profiles = Config::profiles().await;
    let Some(target) = RemoteProfileSnapshot::for_uid(&profiles.latest_arc(), uid) else {
        return Ok(());
    };
    let Some(version_url) = version_endpoint(&target)? else {
        return Ok(());
    };
    let version = fetch_revision(&version_url, is_allowed_subscription_url).await?;
    let source = source_key(&target, &version_url);
    let receipt_path = dirs::app_home_dir()?.join("subscription-revisions").join(format!(
        "{}.json",
        URL_SAFE_NO_PAD.encode(Sha256::digest(uid.as_bytes()))
    ));
    let receipt: Option<RevisionReceipt> = tokio::fs::read(&receipt_path)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok());
    if receipt
        .as_ref()
        .is_some_and(|receipt| receipt.matches(version, &source, &target))
    {
        return Ok(());
    }
    if RemoteProfileSnapshot::for_uid(&profiles.latest_arc(), uid).as_ref() != Some(&target) {
        return Ok(());
    }
    let original = profiles::remote_source_bytes(&target).await?;
    let Some(file) = refresh_versioned_subscription(&target, original).await? else {
        return Ok(());
    };
    let receipt = RevisionReceipt {
        version,
        source,
        file: file.to_string(),
    };
    tokio::fs::create_dir_all(receipt_path.parent().context("Missing receipt directory")?).await?;
    help::save_yaml_str(&receipt_path, &serde_json::to_string(&receipt)?, None).await?;
    Ok(())
}

async fn refresh_versioned_subscription(
    target: &RemoteProfileSnapshot,
    original_source: Option<Vec<u8>>,
) -> Result<Option<tristr::alias::String>> {
    let source = subscription_source(&target.url)?;
    let downloaded = download_subscription(source.as_str(), target.options.as_ref(), ProxyType::None).await?;
    ensure!(
        downloaded.has_nodes_or_providers,
        "New subscription has no nodes or providers"
    );
    let (refresh, companions) = prepare_versioned_refresh(downloaded, target.options.as_ref());
    let write = PROFILE_WRITE_LOCK.lock().await;
    let profiles = Config::profiles().await;
    let published = profiles
        .with_data_modify::<_, _, _, anyhow::Error>(|original| async move {
            if RemoteProfileSnapshot::for_uid(&original, &target.uid).as_ref() != Some(target)
                || profiles::remote_source_bytes(target).await? != original_source
            {
                return Ok((original, None));
            }
            let mut candidate = original.clone();
            let mut staged_files = Vec::new();
            let applied = async {
                for mut item in companions {
                    staged_files.extend(item.file.clone());
                    profiles::append_item(&mut candidate, &mut item).await?;
                }
                let source = profiles::stage_remote_refresh(&mut candidate, target, refresh, original_source).await?;
                staged_files.push(source.staged_file.clone());
                let current = candidate
                    .current
                    .as_deref()
                    .and_then(|uid| candidate.get_item(uid).ok());
                let affects_runtime =
                    profiles::profile_files_match(current.and_then(|item| item.file.as_ref()), Some(&source.file))
                        .await;
                let guard = if affects_runtime {
                    Some(
                        CoreManager::global()
                            .update_config_with_profile_source(&candidate, &original, &[], Some(&source))
                            .await?
                            .map_err(|outcome| anyhow::anyhow!("Subscription was not applied: {outcome}"))?,
                    )
                } else {
                    let path = dirs::app_profiles_dir()?.join(source.staged_file.as_str());
                    let outcome =
                        CoreConfigValidator::validate_config_file_outcome(dirs::path_to_str(&path)?, None).await?;
                    ensure!(outcome.is_valid(), "Subscription was not accepted: {outcome}");
                    source.persist_profiles(&candidate).await?;
                    None
                };
                candidate.get_item_mut(&target.uid)?.file_data = None;
                profiles::cleanup_profile_files(vec![source.staged_file]).await;
                Ok((guard, source.file))
            }
            .await;
            match applied {
                Ok(published) => Ok((candidate, Some(published))),
                Err(error) => {
                    profiles::cleanup_profile_files(staged_files).await;
                    Err(error)
                }
            }
        })
        .await?;
    let Some((guard, file)) = published else {
        return Ok(None);
    };
    if guard.is_some() {
        profiles::activate_selected_nodes();
        announce(Refresh::Clash);
    }
    drop(guard);
    drop(write);
    announce(Refresh::Profiles);
    Ok(Some(file))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::IProfiles;
    use tokio::{
        io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader},
        net::TcpListener,
    };

    #[test]
    fn each_subscription_uses_its_own_uid_and_version_configuration() -> Result<()> {
        let profiles: IProfiles = serde_yaml_ng::from_str(
            "current: a\nitems:\n  - {uid: a, type: remote, url: 'https://example.org/sub', file: a.yaml, option: {version_url: 'https://example.org/version', allow_auto_update: true}}\n  - {uid: b, type: remote, url: 'https://example.org/sub', file: b.yaml, option: {version_url: 'https://another.example/version', allow_auto_update: false}}\n  - {uid: c, type: remote, url: 'https://another.example/sub', file: c.yaml}\n",
        )?;
        let target = RemoteProfileSnapshot::for_uid(&profiles, "a").context("Missing profile")?;
        let version_url = version_endpoint(&target)?.context("Missing version endpoint")?;
        assert_eq!(version_url.as_str(), "https://example.org/version");
        let other = RemoteProfileSnapshot::for_uid(&profiles, "b").context("Missing second profile")?;
        assert!(version_endpoint(&other)?.is_none());
        assert!(
            version_endpoint(&RemoteProfileSnapshot::for_uid(&profiles, "c").context("Missing third profile")?)?
                .is_none()
        );
        let source = source_key(&target, &version_url);
        let receipt = RevisionReceipt {
            version: 1797924429,
            source: source.clone(),
            file: "a.yaml".into(),
        };
        assert!(receipt.matches(1797924429, &source, &target));
        assert!(!receipt.matches(1797924430, &source, &target));
        assert!(!receipt.matches(1797924429, &source, &other));
        assert!(!receipt.matches(
            1797924429,
            &source_key(&target, &Url::parse("https://example.org/other-version")?),
            &target
        ));
        Ok(())
    }

    #[tokio::test]
    async fn version_requests_parse_integer_revisions_and_reject_failed_or_invalid_responses() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = Url::parse(&format!("http://{}/version", listener.local_addr()?))?;
        let server = tokio::spawn(async move {
            for (status, body) in [
                ("200 OK", r#"{"version":1797924429,"updated_at":"mock"}"#),
                ("200 OK", r#"{"other":9}"#),
                ("200 OK", r#"{"version":"7"}"#),
                ("503 Service Unavailable", r#"{"version":9}"#),
            ] {
                let (stream, _) = listener.accept().await?;
                let mut stream = BufReader::new(stream);
                let mut line = std::string::String::new();
                while stream.read_line(&mut line).await? != 0 && line != "\r\n" {
                    line.clear();
                }
                stream
                    .get_mut()
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await?;
            }
            Ok::<_, std::io::Error>(())
        });
        assert_eq!(fetch_revision(&url, is_allowed_subscription_url).await?, 1797924429);
        for _ in 0..3 {
            assert!(fetch_revision(&url, is_allowed_subscription_url).await.is_err());
        }
        server.await??;
        Ok(())
    }
}
