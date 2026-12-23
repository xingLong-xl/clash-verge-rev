use super::PrfItem;
use std::time::Duration;

#[derive(Debug, PartialEq, Eq)]
pub struct SubscriptionSchedule {
    pub interval_seconds: u64,
    pub first_delay: Duration,
}

impl SubscriptionSchedule {
    pub fn for_profile(item: &PrfItem, initializing: bool, now: i64) -> Option<Self> {
        let option = item.option.as_ref()?;
        if item.itype.as_deref() != Some("remote")
            || !option.allow_auto_update.unwrap_or(true)
            || option.version_url.as_deref().is_none_or(|url| url.trim().is_empty())
        {
            return None;
        }
        let mut schedule = Self::new(option.check_interval_seconds(), item.updated, now);
        if initializing && item.updated == Some(0) {
            schedule.first_delay = Duration::ZERO;
        }
        Some(schedule)
    }

    pub fn new(interval_seconds: u64, updated: Option<usize>, now: i64) -> Self {
        let full = Self::interval_duration(interval_seconds);
        let elapsed = updated
            .filter(|updated| *updated > 0)
            .map_or(0, |updated| (now.max(0) as u64).saturating_sub(updated as u64));
        Self {
            interval_seconds,
            first_delay: full.saturating_sub(Duration::from_secs(elapsed)),
        }
    }

    pub const fn interval_duration(interval_seconds: u64) -> Duration {
        Duration::from_secs(interval_seconds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PrfOption;

    #[test]
    fn scheduling_requires_a_remote_profile_with_a_version_endpoint() -> Result<(), Box<dyn std::error::Error>> {
        let mut item: PrfItem = serde_yaml_ng::from_str("type: remote\noption: {allow_auto_update: true}")?;
        assert!(SubscriptionSchedule::for_profile(&item, false, 0).is_none());
        let option = item.option.as_mut().ok_or("missing options")?;
        option.version_url = Some("  ".into());
        assert!(SubscriptionSchedule::for_profile(&item, false, 0).is_none());
        item.option.as_mut().ok_or("missing options")?.version_url = Some("https://example.org/version".into());
        assert_eq!(
            SubscriptionSchedule::for_profile(&item, false, 0).map(|schedule| schedule.interval_seconds),
            Some(60)
        );
        item.option.as_mut().ok_or("missing options")?.allow_auto_update = Some(false);
        assert!(SubscriptionSchedule::for_profile(&item, false, 0).is_none());
        item.itype = Some("local".into());
        item.option.as_mut().ok_or("missing options")?.allow_auto_update = Some(true);
        assert!(SubscriptionSchedule::for_profile(&item, false, 0).is_none());
        Ok(())
    }

    #[test]
    fn second_intervals_take_priority_over_legacy_minutes_and_are_bounded() {
        for (seconds, expected) in [(19, 20), (20, 20), (60, 60), (86_400, 86_400), (86_401, 86_400)] {
            assert_eq!(
                PrfOption {
                    update_interval_seconds: Some(seconds),
                    update_interval: Some(30),
                    ..Default::default()
                }
                .check_interval_seconds(),
                expected
            );
        }
        assert_eq!(
            PrfOption {
                update_interval: Some(30),
                ..Default::default()
            }
            .check_interval_seconds(),
            1800
        );
        assert_eq!(
            PrfOption {
                update_interval: Some(u64::MAX),
                ..Default::default()
            }
            .check_interval_seconds(),
            86_400
        );
    }
}
