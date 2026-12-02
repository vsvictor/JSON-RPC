//! A borrowed map of settings values.
//!
//! Blank values are missing keys. Errors name the key and do not include the value.

use std::{collections::HashMap, fmt, str::FromStr, time::Duration};

/// Borrowed view of a settings map. The map is not copied.
#[derive(Clone, Copy, Debug)]
pub struct Settings<'a> {
    values: &'a HashMap<String, String>,
}

impl<'a> Settings<'a> {
    /// Borrows `values` without copying the map.
    pub fn new(values: &'a HashMap<String, String>) -> Self {
        Self { values }
    }

    /// Returns the original text when `trim` still leaves a character.
    ///
    /// A missing key, `""`, and a whitespace-only value are `None`.
    pub fn get(&self, key: &str) -> Option<&'a str> {
        let value = self.values.get(key)?;
        if value.trim().is_empty() {
            None
        } else {
            Some(value.as_str())
        }
    }

    /// Returns the original text, or `{key} is required` when [`Self::get`] is `None`.
    ///
    /// # Errors
    ///
    /// [`SettingsError::Required`] when the key is missing or blank.
    pub fn required(&self, key: &str) -> Result<String, SettingsError> {
        self.get(key)
            .map(ToOwned::to_owned)
            .ok_or_else(|| SettingsError::required(key))
    }

    /// Parses a trimmed number, or returns `default` when the key is absent.
    ///
    /// # Errors
    ///
    /// [`SettingsError::InvalidNumber`] when the present text is not `T`.
    pub fn number<T>(&self, key: &str, default: T) -> Result<T, SettingsError>
    where
        T: FromStr,
    {
        let Some(value) = self.get(key) else {
            return Ok(default);
        };
        value
            .trim()
            .parse()
            .map_err(|_| SettingsError::invalid_number(key))
    }

    /// Parses a trimmed value. A missing key is `Ok(None)`.
    ///
    /// # Errors
    ///
    /// [`SettingsError::InvalidValue`] when the present text does not parse.
    pub fn parse<T>(&self, key: &str) -> Result<Option<T>, SettingsError>
    where
        T: FromStr,
    {
        let Some(value) = self.get(key) else {
            return Ok(None);
        };
        value
            .trim()
            .parse()
            .map(Some)
            .map_err(|_| SettingsError::invalid_value(key))
    }

    /// [`Self::parse`], with `default` in place of a missing key.
    ///
    /// # Errors
    ///
    /// [`SettingsError::InvalidValue`] when the present text does not parse.
    pub fn parse_or<T>(&self, key: &str, default: T) -> Result<T, SettingsError>
    where
        T: FromStr,
    {
        Ok(self.parse(key)?.unwrap_or(default))
    }

    /// [`Self::parse`], turning a missing key into `{key} is required`.
    ///
    /// # Errors
    ///
    /// [`SettingsError::Required`] when the key is missing or blank.
    /// [`SettingsError::InvalidValue`] when the present text does not parse.
    pub fn parse_required<T>(&self, key: &str) -> Result<T, SettingsError>
    where
        T: FromStr,
    {
        match self.parse(key)? {
            Some(value) => Ok(value),
            None => Err(SettingsError::required(key)),
        }
    }

    /// Reads whole seconds. `0`, including a default of `0`, becomes one second.
    ///
    /// # Errors
    ///
    /// [`SettingsError::InvalidNumber`] when the present text is not an integer.
    pub fn duration_secs(&self, key: &str, default_secs: u64) -> Result<Duration, SettingsError> {
        let seconds = self.number(key, default_secs)?;
        Ok(Duration::from_secs(at_least_one(seconds)))
    }

    /// Reads whole milliseconds. `0`, including a default of `0`, becomes one millisecond.
    ///
    /// # Errors
    ///
    /// [`SettingsError::InvalidNumber`] when the present text is not an integer.
    pub fn duration_millis(
        &self,
        key: &str,
        default_millis: u64,
    ) -> Result<Duration, SettingsError> {
        let millis = self.number(key, default_millis)?;
        Ok(Duration::from_millis(at_least_one(millis)))
    }

    /// Reads a port in `1..=65535`. A missing key returns `default` unchanged.
    ///
    /// # Errors
    ///
    /// [`SettingsError::NotPositive`] when the parsed port is `0`.
    /// [`SettingsError::InvalidNumber`] when the text is not a `u16`, including `65536`.
    pub fn port(&self, key: &str, default: u16) -> Result<u16, SettingsError> {
        let Some(value) = self.get(key) else {
            return Ok(default);
        };
        let parsed = value
            .trim()
            .parse::<u16>()
            .map_err(|_| SettingsError::invalid_number(key))?;
        if parsed == 0 {
            Err(SettingsError::not_positive(key))
        } else {
            Ok(parsed)
        }
    }
}

fn at_least_one(value: u64) -> u64 {
    if value == 0 { 1 } else { value }
}

/// A settings failure. The text names the key and does not include the raw value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SettingsError {
    /// The key is missing or blank.
    Required {
        /// Settings key that was required.
        key: String,
    },
    /// The value is not an integer.
    InvalidNumber {
        /// Settings key whose value did not parse.
        key: String,
    },
    /// The value does not parse as the requested type.
    InvalidValue {
        /// Settings key whose value did not parse.
        key: String,
    },
    /// A port parsed as zero.
    NotPositive {
        /// Settings key whose port was zero.
        key: String,
    },
}

impl SettingsError {
    fn required(key: &str) -> Self {
        Self::Required {
            key: key.to_owned(),
        }
    }

    fn invalid_number(key: &str) -> Self {
        Self::InvalidNumber {
            key: key.to_owned(),
        }
    }

    fn invalid_value(key: &str) -> Self {
        Self::InvalidValue {
            key: key.to_owned(),
        }
    }

    fn not_positive(key: &str) -> Self {
        Self::NotPositive {
            key: key.to_owned(),
        }
    }
}

impl fmt::Display for SettingsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Required { key } => write!(formatter, "{key} is required"),
            Self::InvalidNumber { key } => write!(formatter, "invalid numeric value for {key}"),
            Self::InvalidValue { key } => write!(formatter, "invalid value for {key}"),
            Self::NotPositive { key } => write!(formatter, "{key} must be positive"),
        }
    }
}

impl std::error::Error for SettingsError {}

/// Builds a value from a [`Settings`] map.
pub trait FromSettings: Sized {
    /// Reads `settings`.
    ///
    /// # Errors
    ///
    /// [`SettingsError`] when a required key is missing or a value does not parse.
    fn from_settings(settings: &Settings<'_>) -> Result<Self, SettingsError>;

    /// Reads `values` through [`Settings::new`].
    ///
    /// # Errors
    ///
    /// Same as [`Self::from_settings`].
    fn from_values(values: &HashMap<String, String>) -> Result<Self, SettingsError> {
        Self::from_settings(&Settings::new(values))
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, time::Duration};

    use crate::{FromSettings, RateLimitConfig, Settings};

    fn values(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[derive(Debug, PartialEq, Eq, FromSettings)]
    #[settings(prefix = "HELLO_")]
    struct GreetingSettings {
        greeting: String,
        #[setting(default = "fallback")]
        label: String,
        #[setting(key = "EXACT")]
        exact: String,
        note: Option<String>,
    }

    #[test]
    fn required_string_keeps_spaces_and_a_default_fills_a_blank_key() {
        let missing = values(&[]);
        let error = GreetingSettings::from_values(&missing).unwrap_err();
        assert_eq!(error.to_string(), "HELLO_GREETING is required");

        let blank = values(&[("HELLO_GREETING", "   ")]);
        let error = GreetingSettings::from_values(&blank).unwrap_err();
        assert_eq!(error.to_string(), "HELLO_GREETING is required");

        let spaced = values(&[
            ("HELLO_GREETING", " n "),
            ("HELLO_LABEL", " n "),
            ("EXACT", "kept"),
            ("HELLO_NOTE", " n "),
        ]);
        let view = Settings::new(&spaced);
        assert_eq!(view.get("HELLO_GREETING"), Some(" n "));
        assert_eq!(view.get("HELLO_LABEL"), Some(" n "));
        assert_eq!(view.get("ABSENT"), None);
        let parsed = GreetingSettings::from_settings(&view).unwrap();
        assert_eq!(parsed.greeting, " n ");
        assert_eq!(parsed.label, " n ");
        assert_eq!(parsed.exact, "kept");
        assert_eq!(parsed.note.as_deref(), Some(" n "));

        let defaults = values(&[("HELLO_GREETING", "hi"), ("EXACT", "kept")]);
        let parsed = GreetingSettings::from_values(&defaults).unwrap();
        assert_eq!(parsed.label, "fallback");
        assert_eq!(parsed.note, None);

        let blank_label = values(&[
            ("HELLO_GREETING", "hi"),
            ("HELLO_LABEL", "   "),
            ("EXACT", "kept"),
            ("HELLO_NOTE", ""),
        ]);
        let parsed = GreetingSettings::from_values(&blank_label).unwrap();
        assert_eq!(parsed.label, "fallback");
        assert_eq!(parsed.note, None);
    }

    #[derive(Debug, PartialEq, Eq, FromSettings)]
    #[settings(prefix = "NET_")]
    struct EndpointSettings {
        #[setting(port, default = 8080)]
        port: u16,
        #[setting(secs, default = 9)]
        wait: Duration,
        #[setting(millis, default = 9)]
        tick: Duration,
    }

    #[derive(Debug, PartialEq, Eq, FromSettings)]
    #[settings(prefix = "ZERO_")]
    struct ZeroDuration {
        #[setting(secs, default = 0)]
        wait: Duration,
        #[setting(millis, default = 0)]
        tick: Duration,
    }

    #[test]
    fn port_zero_names_the_key_and_duration_zero_becomes_one() {
        let missing = values(&[]);
        let parsed = EndpointSettings::from_values(&missing).unwrap();
        assert_eq!(parsed.port, 8080);
        assert_eq!(parsed.wait, Duration::from_secs(9));
        assert_eq!(parsed.tick, Duration::from_millis(9));

        let zero_default = ZeroDuration::from_values(&missing).unwrap();
        assert_eq!(zero_default.wait, Duration::from_secs(1));
        assert_eq!(zero_default.tick, Duration::from_millis(1));

        let direct = Settings::new(&missing);
        assert_eq!(
            direct.duration_secs("WAIT", 0).unwrap(),
            Duration::from_secs(1)
        );
        assert_eq!(
            direct.duration_millis("TICK", 0).unwrap(),
            Duration::from_millis(1)
        );
        assert_eq!(direct.port("NET_PORT", 8080).unwrap(), 8080);

        let zero = values(&[("NET_PORT", "0"), ("NET_WAIT", "0"), ("NET_TICK", "0")]);
        let error = EndpointSettings::from_values(&zero).unwrap_err();
        assert_eq!(error.to_string(), "NET_PORT must be positive");
        assert!(error.to_string().contains("NET_PORT"));

        let high = values(&[
            ("NET_PORT", " 65535 "),
            ("NET_WAIT", "0"),
            ("NET_TICK", "0"),
        ]);
        let parsed = EndpointSettings::from_values(&high).unwrap();
        assert_eq!(parsed.port, 65535);
        assert_eq!(parsed.wait, Duration::from_secs(1));
        assert_eq!(parsed.tick, Duration::from_millis(1));

        let overflow = values(&[("NET_PORT", "65536")]);
        let error = EndpointSettings::from_values(&overflow).unwrap_err();
        assert_eq!(error.to_string(), "invalid numeric value for NET_PORT");
    }

    #[derive(Debug, PartialEq, Eq, FromSettings)]
    #[settings(prefix = "NUM_")]
    struct NumberSettings {
        count: u32,
        #[setting(default = 2)]
        fallback: u32,
    }

    #[test]
    fn unparsed_number_names_the_key_and_hides_the_value() {
        let secret = values(&[("COUNT", "secret")]);
        let error = Settings::new(&secret)
            .number::<u64>("COUNT", 1)
            .unwrap_err();
        assert_eq!(error.to_string(), "invalid numeric value for COUNT");
        assert!(!error.to_string().contains("secret"));

        let derived = values(&[("NUM_COUNT", "secret"), ("NUM_FALLBACK", " 6 ")]);
        let error = NumberSettings::from_values(&derived).unwrap_err();
        assert_eq!(error.to_string(), "invalid value for NUM_COUNT");
        assert!(!error.to_string().contains("secret"));

        let blank = values(&[("NUM_COUNT", "   "), ("NUM_FALLBACK", " ")]);
        let error = NumberSettings::from_values(&blank).unwrap_err();
        assert_eq!(error.to_string(), "NUM_COUNT is required");

        let parsed = values(&[("NUM_COUNT", " 4 ")]);
        let parsed = NumberSettings::from_values(&parsed).unwrap();
        assert_eq!(parsed.count, 4);
        assert_eq!(parsed.fallback, 2);
    }

    #[derive(Debug, PartialEq, Eq, FromSettings)]
    #[settings(prefix = "CHILD_")]
    struct ChildSettings {
        title: String,
    }

    fn read_flag(settings: &Settings<'_>) -> Result<bool, crate::SettingsError> {
        settings.parse_required("FLAG")
    }

    #[derive(Debug, PartialEq, Eq, FromSettings)]
    #[settings(prefix = "APP_")]
    struct ComposedSettings {
        maybe: Option<u32>,
        #[setting(min = 4, default = 0)]
        floor: u32,
        #[setting(nested)]
        child: ChildSettings,
        #[setting(with = read_flag)]
        flag: bool,
    }

    #[test]
    fn option_min_nested_and_with_share_one_settings_map() {
        let missing_option = values(&[
            ("APP_MAYBE", "   "),
            ("APP_FLOOR", "0"),
            ("CHILD_TITLE", "inside"),
            ("FLAG", " true "),
        ]);
        let parsed = ComposedSettings::from_values(&missing_option).unwrap();
        assert_eq!(parsed.maybe, None);
        assert_eq!(parsed.floor, 4);
        assert_eq!(parsed.child.title, "inside");
        assert!(parsed.flag);

        let present = values(&[
            ("APP_MAYBE", " 8 "),
            ("APP_FLOOR", "9"),
            ("CHILD_TITLE", "inside"),
            ("FLAG", "false"),
        ]);
        let parsed = ComposedSettings::from_values(&present).unwrap();
        assert_eq!(parsed.maybe, Some(8));
        assert_eq!(parsed.floor, 9);
        assert!(!parsed.flag);

        let missing_child = values(&[("APP_FLOOR", "1"), ("FLAG", "true")]);
        let error = ComposedSettings::from_values(&missing_child).unwrap_err();
        assert_eq!(error.to_string(), "CHILD_TITLE is required");
    }

    #[test]
    fn rate_limit_from_prefix_keeps_defaults_and_a_present_zero() {
        let empty = values(&[]);
        let config = RateLimitConfig::from_prefix(&Settings::new(&empty), "LIMIT").unwrap();
        assert_eq!(
            config,
            RateLimitConfig {
                per_minute: 10,
                burst: 5,
            }
        );

        let set = values(&[("LIMIT_PER_MINUTE", " 12 "), ("LIMIT_BURST", "3")]);
        let config = RateLimitConfig::from_prefix(&Settings::new(&set), "LIMIT").unwrap();
        assert_eq!(config.per_minute, 12);
        assert_eq!(config.burst, 3);

        let zeros = values(&[("LIMIT_PER_MINUTE", "0"), ("LIMIT_BURST", "0")]);
        let config = RateLimitConfig::from_prefix(&Settings::new(&zeros), "LIMIT").unwrap();
        assert_eq!(config.per_minute, 0);
        assert_eq!(config.burst, 0);

        let blank = values(&[("LIMIT_PER_MINUTE", " "), ("LIMIT_BURST", "")]);
        let config = RateLimitConfig::from_prefix(&Settings::new(&blank), "LIMIT").unwrap();
        assert_eq!(config.per_minute, 10);
        assert_eq!(config.burst, 5);

        let bad = values(&[("LIMIT_PER_MINUTE", "nope")]);
        let error = RateLimitConfig::from_prefix(&Settings::new(&bad), "LIMIT").unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid numeric value for LIMIT_PER_MINUTE"
        );
        assert!(!error.to_string().contains("nope"));
    }
}
