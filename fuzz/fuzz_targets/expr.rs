//! The expression language: condition, filter, key condition, update and projection expressions
//! with their placeholder maps, through `expr::parse_request`, then evaluation, key conditions,
//! update validation and application, and projection against a sample item.
//!
//! Input: one line per part, its first character saying which:
//!
//! ```text
//! C attribute_exists(#n) AND size(tags) > :v     condition
//! F ...  K ...  U ...  P ...                       filter, key condition, update, projection
//! #n name                                          a name placeholder
//! :v N 1                                           a value placeholder (src/lib.rs: parse_value)
//! ```
//!
//! Without any `#` or `:` line, the placeholders the expressions use are defined for them.
//!
//! Properties: no panic, no stack overflow (2 MiB of stack), a refusal is a validation error
//! with a message, and updates that DynamoDB documents as idempotent are.
#![no_main]

use dynamoxy_core::expr::{
    self, ExpressionInput, Names, Projector, Values, apply_update, condition_values_size, condition_paths, evaluate,
    is_idempotent, key_condition, project, sort_key_matches, validate_update,
};
use dynamoxy_core::value::{Item, ValueType, item_size};
use dynamoxy_fuzz::{assert_refusal, on_runtime_stack, parse_value, placeholders, sample_item, sample_value};
use libfuzzer_sys::fuzz_target;

#[derive(Default)]
struct Input {
    condition: Option<String>,
    filter: Option<String>,
    key_condition: Option<String>,
    update: Option<String>,
    projection: Option<String>,
    names: Names,
    values: Values,
}

fn parse_input(text: &str) -> Input {
    let mut input = Input::default();
    let mut defined = false;
    for line in text.lines() {
        let Some(tag) = line.chars().next() else { continue };
        let rest = line[tag.len_utf8()..].strip_prefix(' ').unwrap_or(&line[tag.len_utf8()..]).to_owned();
        match tag {
            'C' => input.condition = Some(rest),
            'F' => input.filter = Some(rest),
            'K' => input.key_condition = Some(rest),
            'U' => input.update = Some(rest),
            'P' => input.projection = Some(rest),
            '#' | ':' => {
                defined = true;
                let (key, value) = line.split_once(' ').unwrap_or((line, ""));
                if tag == '#' {
                    input.names.insert(key.to_owned(), value.to_owned());
                } else if let Some(value) = parse_value(value) {
                    input.values.insert(key.to_owned(), value);
                }
            }
            _ => {}
        }
    }
    if !defined {
        let texts = [&input.condition, &input.filter, &input.key_condition, &input.update, &input.projection];
        for text in texts.into_iter().flatten() {
            for name in placeholders(text, '#') {
                let attribute = name[1..].to_owned();
                input.names.insert(name, attribute);
            }
            for value in placeholders(text, ':') {
                let sample = sample_value(&value);
                input.values.insert(value, sample);
            }
        }
    }
    input
}

fn check(input: Input) {
    let request = ExpressionInput {
        condition: input.condition.as_deref(),
        filter: input.filter.as_deref(),
        key_condition: input.key_condition.as_deref(),
        update: input.update.as_deref(),
        projection: input.projection.as_deref(),
    };
    let parsed = match expr::parse_request(request, &input.names, &input.values) {
        Ok(parsed) => parsed,
        Err(error) => return assert_refusal(&error, &[]),
    };
    let item = sample_item();
    for condition in [&parsed.condition, &parsed.filter].into_iter().flatten() {
        evaluate(condition, &item);
        evaluate(condition, &Item::new());
        condition_paths(condition);
        condition_values_size(condition);
    }
    if let Some(condition) = &parsed.key_condition {
        match key_condition(condition, ("pk", ValueType::S), Some(("sk", ValueType::N))) {
            Ok(key) => {
                if let Some((_, sort)) = &key.sort {
                    sort_key_matches(&item["sk"], sort);
                    sort_key_matches(&item["pk"], sort);
                }
            }
            Err(error) => assert_refusal(&error, &[]),
        }
        if let Err(error) = key_condition(condition, ("pk", ValueType::S), None) {
            assert_refusal(&error, &[]);
        }
    }
    if let Some(update) = &parsed.update {
        match validate_update(update, &["pk", "sk"]) {
            Err(error) => assert_refusal(&error, &[]),
            Ok(()) => {
                for before in [item.clone(), Item::from([("pk".to_owned(), item["pk"].clone())])] {
                    match apply_update(update, &before) {
                        Err(error) => assert_refusal(&error, &[]),
                        Ok(after) => {
                            item_size(&after);
                            if is_idempotent(update) {
                                let again = apply_update(update, &after);
                                assert_eq!(
                                    again.as_ref().ok(),
                                    Some(&after),
                                    "an idempotent update changed its result"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    if let Some(paths) = &parsed.projection {
        let projected = project(&item, paths);
        assert_eq!(Projector::new(paths).apply(&item), projected, "Projector and project() differ");
    }
}

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else { return };
    let input = parse_input(text);
    on_runtime_stack(move || check(input));
});
