// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Settings for admission by rationd (fork-only).

use crate::ration::RationCost;
use bytesize::ByteSize;
use serde::Deserialize;
use std::fmt;

/// The cost rationd assumes for matching tests while they have no history of
/// their own (fork-only).
///
/// Once a test has been measured, rationd projects its cost from its history
/// instead. Without this setting, a test without history costs what its
/// binary's other tests cost, else rationd's configured default.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "config-schema", schemars(deny_unknown_fields))]
#[serde(rename_all = "kebab-case")]
pub struct RationCostConfig {
    /// CPU cores. Defaults to the test's `threads-required`.
    #[serde(default)]
    pub cpu: Option<f64>,
    /// Anonymous memory, for example `"4GiB"`.
    #[serde(default)]
    #[cfg_attr(feature = "config-schema", schemars(with = "Option<String>"))]
    pub mem: Option<ByteSize>,
    /// The share of the GPU, from 0 to 1.
    #[serde(default)]
    pub gpu: Option<f64>,
    /// GPU memory, for example `"2GiB"`.
    #[serde(default)]
    #[cfg_attr(feature = "config-schema", schemars(with = "Option<String>"))]
    pub vram: Option<ByteSize>,
}

impl RationCostConfig {
    /// Returns the cost for a test that requires `threads_required` threads.
    pub(crate) fn to_cost(&self, threads_required: usize) -> RationCost {
        RationCost {
            cpu: self.cpu.unwrap_or(threads_required as f64).max(0.0),
            mem: self.mem.map_or(0, |size| size.as_u64()),
            gpu: self.gpu.unwrap_or(0.0).clamp(0.0, 1.0),
            vram: self.vram.map_or(0, |size| size.as_u64()),
        }
    }
}

/// A named resource a test holds while it runs, in rationd's claim syntax
/// (fork-only).
///
/// `name` holds one unit, `name:N` holds N units, and `name:read` is a read
/// hold shared with other read holds. rationd configures each resource's
/// capacity, for example the number of test accounts on a grid, and enforces
/// it across all clients on the machine.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "config-schema", schemars(transparent))]
pub struct RationClaim(String);

impl RationClaim {
    /// Returns the claim as rationd expects it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RationClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RationClaim {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct V;

        impl serde::de::Visitor<'_> for V {
            type Value = RationClaim;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                write!(
                    formatter,
                    "a resource name without whitespace, optionally followed by \
                     \":N\" (N units) or \":read\""
                )
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                let name = match v.rsplit_once(':') {
                    Some((name, "read")) => name,
                    Some((name, amount))
                        if !amount.is_empty() && amount.bytes().all(|b| b.is_ascii_digit()) =>
                    {
                        if amount.parse::<u32>().is_ok_and(|amount| amount > 0) {
                            name
                        } else {
                            return Err(E::invalid_value(serde::de::Unexpected::Str(v), &self));
                        }
                    }
                    _ => v,
                };
                if name.is_empty() || name.chars().any(char::is_whitespace) {
                    return Err(E::invalid_value(serde::de::Unexpected::Str(v), &self));
                }
                Ok(RationClaim(v.to_owned()))
            }
        }

        deserializer.deserialize_str(V)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claims_follow_rationds_syntax() {
        for (input, valid) in [
            ("grid:aditi-avatars", true),
            ("grid:aditi-avatars:2", true),
            ("checkout:/home/me/repo:read", true),
            ("gpu", true),
            ("", false),
            (":read", false),
            ("two words", false),
            ("grid:0", false),
            ("grid:99999999999", false),
        ] {
            let parsed: Result<RationClaim, _> =
                serde_json::from_value(serde_json::Value::String(input.to_owned()));
            assert_eq!(parsed.is_ok(), valid, "claim {input:?}: {parsed:?}");
        }
    }

    #[test]
    fn costs_fill_in_threads_required() {
        let config: RationCostConfig =
            toml::from_str("gpu = 0.34\nmem = \"4GiB\"").expect("valid cost");
        assert_eq!(
            config.to_cost(2),
            RationCost {
                cpu: 2.0,
                mem: 4 << 30,
                gpu: 0.34,
                vram: 0,
            },
            "cpu comes from threads-required"
        );
        let config: RationCostConfig = toml::from_str("cpu = 0.5\ngpu = 3.0").expect("valid cost");
        assert_eq!(config.to_cost(4).cpu, 0.5);
        assert_eq!(config.to_cost(4).gpu, 1.0, "a GPU share is at most 1");
    }
}
