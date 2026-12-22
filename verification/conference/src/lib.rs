//! A host linked against v0.4.0 cannot silently accept keyed creation.
//! Check the missing symbol directly. The keyed build uses it in the
//! matrix instead. HTTP status handling belongs to the transport host.
#![cfg_attr(
    not(feature = "keyed"),
    doc = r#"
```compile_fail,E0432
use sins::engine::host::ops::conference::create_by_key;
```
"#
)]
