use std::collections::HashSet;

/// Property filter mode for controlling which properties are included in MVT tiles
#[derive(Debug, Clone)]
pub(super) enum PropertyFilter {
    /// Include all properties
    All,
    /// Only include properties in the allowlist
    Allow(HashSet<String>),
    /// Exclude properties in the blocklist
    Block(HashSet<String>),
}

impl PropertyFilter {
    /// Parse property filter from configuration
    pub(super) fn from_config(config: Option<Vec<String>>) -> Self {
        match config {
            None => Self::All,
            Some(ref props) if props.is_empty() || (props.len() == 1 && props[0] == "*") => {
                Self::All
            }
            Some(props) => {
                if props.iter().any(|p| p.starts_with('!')) {
                    let blocked = props
                        .iter()
                        .filter(|p| p.starts_with('!'))
                        .map(|p| p.trim_start_matches('!').to_string())
                        .collect();
                    Self::Block(blocked)
                } else {
                    Self::Allow(props.into_iter().collect())
                }
            }
        }
    }

    /// Check if a property should be included
    pub(super) fn should_include(&self, property: &str) -> bool {
        match self {
            Self::All => true,
            Self::Allow(allowed) => allowed.contains(property),
            Self::Block(blocked) => !blocked.contains(property),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ====================
    // Configuration Parsing Tests
    // ====================

    #[test]
    fn test_from_config_none() {
        // None configuration should result in All mode
        let filter = PropertyFilter::from_config(None);
        match filter {
            PropertyFilter::All => (),
            _ => panic!("Expected PropertyFilter::All"),
        }
    }

    #[test]
    fn test_from_config_empty_vec() {
        // Empty vector should result in All mode
        let filter = PropertyFilter::from_config(Some(vec![]));
        match filter {
            PropertyFilter::All => (),
            _ => panic!("Expected PropertyFilter::All"),
        }
    }

    #[test]
    fn test_from_config_single_star() {
        // Single "*" should result in All mode
        let filter = PropertyFilter::from_config(Some(vec!["*".to_string()]));
        match filter {
            PropertyFilter::All => (),
            _ => panic!("Expected PropertyFilter::All"),
        }
    }

    #[test]
    fn test_from_config_allowlist_single_property() {
        // Single property name should create allowlist
        let filter = PropertyFilter::from_config(Some(vec!["name".to_string()]));
        match filter {
            PropertyFilter::Allow(set) => {
                assert_eq!(set.len(), 1);
                assert!(set.contains("name"));
            }
            _ => panic!("Expected PropertyFilter::Allow"),
        }
    }

    #[test]
    fn test_from_config_allowlist_multiple_properties() {
        // Multiple property names should create allowlist
        let filter = PropertyFilter::from_config(Some(vec![
            "name".to_string(),
            "age".to_string(),
            "email".to_string(),
        ]));
        match filter {
            PropertyFilter::Allow(set) => {
                assert_eq!(set.len(), 3);
                assert!(set.contains("name"));
                assert!(set.contains("age"));
                assert!(set.contains("email"));
            }
            _ => panic!("Expected PropertyFilter::Allow"),
        }
    }

    #[test]
    fn test_from_config_blocklist_single_property() {
        // Single property with "!" prefix should create blocklist
        let filter = PropertyFilter::from_config(Some(vec!["!internal".to_string()]));
        match filter {
            PropertyFilter::Block(set) => {
                assert_eq!(set.len(), 1);
                assert!(set.contains("internal"));
            }
            _ => panic!("Expected PropertyFilter::Block"),
        }
    }

    #[test]
    fn test_from_config_blocklist_multiple_properties() {
        // Multiple properties with "!" prefix should create blocklist
        let filter = PropertyFilter::from_config(Some(vec![
            "!_private".to_string(),
            "!_internal".to_string(),
            "!_hidden".to_string(),
        ]));
        match filter {
            PropertyFilter::Block(set) => {
                assert_eq!(set.len(), 3);
                assert!(set.contains("_private"));
                assert!(set.contains("_internal"));
                assert!(set.contains("_hidden"));
            }
            _ => panic!("Expected PropertyFilter::Block"),
        }
    }

    #[test]
    fn test_from_config_mixed_mode_becomes_blocklist() {
        // Mixed mode (some with "!", some without) should prioritize blocklist
        // This tests the current implementation behavior
        let filter = PropertyFilter::from_config(Some(vec![
            "name".to_string(),
            "!_private".to_string(),
            "age".to_string(),
        ]));
        match filter {
            PropertyFilter::Block(set) => {
                assert_eq!(set.len(), 1);
                assert!(set.contains("_private"));
            }
            _ => panic!("Expected PropertyFilter::Block in mixed mode"),
        }
    }

    #[test]
    fn test_from_config_blocklist_strips_exclamation() {
        // Verify that "!" is properly stripped from blocklist entries
        let filter =
            PropertyFilter::from_config(Some(vec!["!foo".to_string(), "!bar".to_string()]));
        match filter {
            PropertyFilter::Block(set) => {
                assert!(set.contains("foo"));
                assert!(set.contains("bar"));
                assert!(!set.contains("!foo"));
                assert!(!set.contains("!bar"));
            }
            _ => panic!("Expected PropertyFilter::Block"),
        }
    }

    #[test]
    fn test_from_config_allowlist_preserves_names() {
        // Verify that allowlist preserves exact property names
        let filter = PropertyFilter::from_config(Some(vec![
            "CamelCase".to_string(),
            "snake_case".to_string(),
            "kebab-case".to_string(),
            "dot.notation".to_string(),
        ]));
        match filter {
            PropertyFilter::Allow(set) => {
                assert_eq!(set.len(), 4);
                assert!(set.contains("CamelCase"));
                assert!(set.contains("snake_case"));
                assert!(set.contains("kebab-case"));
                assert!(set.contains("dot.notation"));
            }
            _ => panic!("Expected PropertyFilter::Allow"),
        }
    }

    // ====================
    // Filter Application Tests
    // ====================

    #[test]
    fn test_should_include_all_mode() {
        let filter = PropertyFilter::All;

        // All mode should include everything
        assert!(filter.should_include("name"));
        assert!(filter.should_include("age"));
        assert!(filter.should_include("_private"));
        assert!(filter.should_include(""));
        assert!(filter.should_include("special!@#$%"));
    }

    #[test]
    fn test_should_include_allow_mode() {
        let mut allowed = HashSet::new();
        allowed.insert("name".to_string());
        allowed.insert("age".to_string());
        allowed.insert("email".to_string());
        let filter = PropertyFilter::Allow(allowed);

        // Should include only allowed properties
        assert!(filter.should_include("name"));
        assert!(filter.should_include("age"));
        assert!(filter.should_include("email"));

        // Should not include non-allowed properties
        assert!(!filter.should_include("phone"));
        assert!(!filter.should_include("address"));
        assert!(!filter.should_include(""));
    }

    #[test]
    fn test_should_include_block_mode() {
        let mut blocked = HashSet::new();
        blocked.insert("_private".to_string());
        blocked.insert("_internal".to_string());
        blocked.insert("password".to_string());
        let filter = PropertyFilter::Block(blocked);

        // Should not include blocked properties
        assert!(!filter.should_include("_private"));
        assert!(!filter.should_include("_internal"));
        assert!(!filter.should_include("password"));

        // Should include non-blocked properties
        assert!(filter.should_include("name"));
        assert!(filter.should_include("age"));
        assert!(filter.should_include("email"));
        assert!(filter.should_include(""));
    }

    #[test]
    fn test_should_include_case_sensitivity() {
        // Test that property filtering is case-sensitive
        let mut allowed = HashSet::new();
        allowed.insert("Name".to_string());
        allowed.insert("AGE".to_string());
        let filter = PropertyFilter::Allow(allowed);

        // Exact case should match
        assert!(filter.should_include("Name"));
        assert!(filter.should_include("AGE"));

        // Different case should not match
        assert!(!filter.should_include("name"));
        assert!(!filter.should_include("NAME"));
        assert!(!filter.should_include("age"));
        assert!(!filter.should_include("Age"));
    }

    #[test]
    fn test_should_include_special_characters() {
        // Test property names with special characters
        let mut allowed = HashSet::new();
        allowed.insert("property-with-dashes".to_string());
        allowed.insert("property.with.dots".to_string());
        allowed.insert("property_with_underscores".to_string());
        allowed.insert("property:with:colons".to_string());
        allowed.insert("property/with/slashes".to_string());
        allowed.insert("property@with@ats".to_string());
        let filter = PropertyFilter::Allow(allowed);

        assert!(filter.should_include("property-with-dashes"));
        assert!(filter.should_include("property.with.dots"));
        assert!(filter.should_include("property_with_underscores"));
        assert!(filter.should_include("property:with:colons"));
        assert!(filter.should_include("property/with/slashes"));
        assert!(filter.should_include("property@with@ats"));

        // Without exact match
        assert!(!filter.should_include("property-with-dashes2"));
        assert!(!filter.should_include("other"));
    }

    #[test]
    fn test_should_include_empty_string() {
        // Test handling of empty string property names
        let mut allowed = HashSet::new();
        allowed.insert("".to_string());
        allowed.insert("name".to_string());
        let filter = PropertyFilter::Allow(allowed);

        assert!(filter.should_include(""));
        assert!(filter.should_include("name"));
        assert!(!filter.should_include("other"));
    }

    #[test]
    fn test_should_include_unicode_properties() {
        // Test property names with unicode characters
        let mut allowed = HashSet::new();
        allowed.insert("名前".to_string()); // Japanese for "name"
        allowed.insert("возраст".to_string()); // Russian for "age"
        allowed.insert("🎉emoji🎉".to_string());
        let filter = PropertyFilter::Allow(allowed);

        assert!(filter.should_include("名前"));
        assert!(filter.should_include("возраст"));
        assert!(filter.should_include("🎉emoji🎉"));
        assert!(!filter.should_include("other"));
    }

    #[test]
    fn test_should_include_whitespace_in_names() {
        // Test property names with whitespace
        let mut allowed = HashSet::new();
        allowed.insert("property with spaces".to_string());
        allowed.insert("  leading".to_string());
        allowed.insert("trailing  ".to_string());
        let filter = PropertyFilter::Allow(allowed);

        assert!(filter.should_include("property with spaces"));
        assert!(filter.should_include("  leading"));
        assert!(filter.should_include("trailing  "));
        assert!(!filter.should_include("property with spaces ")); // Different spacing
    }

    #[test]
    fn test_blocklist_does_not_affect_other_properties() {
        // Verify blocklist only blocks specific properties
        let mut blocked = HashSet::new();
        blocked.insert("secret".to_string());
        let filter = PropertyFilter::Block(blocked);

        // Many properties should still be allowed
        let allowed_props = vec![
            "name",
            "age",
            "email",
            "phone",
            "address",
            "city",
            "state",
            "zip",
            "country",
            "latitude",
            "longitude",
            "timestamp",
            "id",
            "uuid",
        ];

        for prop in allowed_props {
            assert!(
                filter.should_include(prop),
                "Property '{}' should be included",
                prop
            );
        }

        // Only the blocked one should be excluded
        assert!(!filter.should_include("secret"));
    }

    #[test]
    fn test_allowlist_rejects_all_other_properties() {
        // Verify allowlist only allows specific properties
        let mut allowed = HashSet::new();
        allowed.insert("name".to_string());
        allowed.insert("age".to_string());
        let filter = PropertyFilter::Allow(allowed);

        // Only allowed properties should pass
        assert!(filter.should_include("name"));
        assert!(filter.should_include("age"));

        // All others should be rejected
        let rejected_props = vec![
            "email",
            "phone",
            "address",
            "city",
            "state",
            "zip",
            "country",
            "latitude",
            "longitude",
            "timestamp",
            "id",
            "uuid",
        ];

        for prop in rejected_props {
            assert!(
                !filter.should_include(prop),
                "Property '{}' should not be included",
                prop
            );
        }
    }

    // ====================
    // Round-trip and Integration Tests
    // ====================

    #[test]
    fn test_roundtrip_all_mode() {
        let filter = PropertyFilter::from_config(None);
        let properties = vec!["a", "b", "c", "d", "e"];

        for prop in properties {
            assert!(filter.should_include(prop));
        }
    }

    #[test]
    fn test_roundtrip_allowlist() {
        let config = Some(vec!["allowed1".to_string(), "allowed2".to_string()]);
        let filter = PropertyFilter::from_config(config);

        assert!(filter.should_include("allowed1"));
        assert!(filter.should_include("allowed2"));
        assert!(!filter.should_include("not_allowed"));
    }

    #[test]
    fn test_roundtrip_blocklist() {
        let config = Some(vec!["!blocked1".to_string(), "!blocked2".to_string()]);
        let filter = PropertyFilter::from_config(config);

        assert!(!filter.should_include("blocked1"));
        assert!(!filter.should_include("blocked2"));
        assert!(filter.should_include("allowed"));
    }

    #[test]
    fn test_debug_impl() {
        // Ensure Debug trait works for all variants
        let all = PropertyFilter::All;
        let debug_str = format!("{:?}", all);
        assert!(debug_str.contains("All"));

        let mut allowed = HashSet::new();
        allowed.insert("test".to_string());
        let allow = PropertyFilter::Allow(allowed);
        let debug_str = format!("{:?}", allow);
        assert!(debug_str.contains("Allow"));

        let mut blocked = HashSet::new();
        blocked.insert("test".to_string());
        let block = PropertyFilter::Block(blocked);
        let debug_str = format!("{:?}", block);
        assert!(debug_str.contains("Block"));
    }

    #[test]
    fn test_clone_impl() {
        // Ensure Clone trait works for all variants
        let all = PropertyFilter::All;
        let all_clone = all.clone();
        match all_clone {
            PropertyFilter::All => (),
            _ => panic!("Clone failed for All"),
        }

        let mut allowed = HashSet::new();
        allowed.insert("test".to_string());
        let allow = PropertyFilter::Allow(allowed);
        let allow_clone = allow.clone();
        match allow_clone {
            PropertyFilter::Allow(set) => {
                assert!(set.contains("test"));
            }
            _ => panic!("Clone failed for Allow"),
        }
    }
}
