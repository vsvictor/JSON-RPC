//! Registration macro for server plugins.
//!
//! `rpc_api` adds `register_methods` to an inherent impl.
//! The method name is the `name` literal. The function identifier is not registered.
//! An inline module gets a contract trait instead.
//!
//! `FromSettings` derives a reader of a settings map. Generated paths use
//! `json_rpc_server`.

use proc_macro::TokenStream;

mod from_settings;
mod rpc_api;

/// Derives `FromSettings` for a struct with named fields.
///
/// The generated impl calls `json_rpc_server`. `rpc_api` is a separate macro.
#[proc_macro_derive(FromSettings, attributes(settings, setting))]
pub fn derive_from_settings(input: TokenStream) -> TokenStream {
    match from_settings::expand(input.into()) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

/// Registers every `#[rpc]` method in an inherent impl, or builds a contract
/// trait from an inline module.
///
/// On an impl, the macro adds `register_methods` or `register_methods_limited`.
/// A bare `#[rpc]` outside `rpc_api` is left for the compiler: this crate does
/// not define `rpc` unless a bare marker cannot be carried inside the attribute.
#[proc_macro_attribute]
pub fn rpc_api(attr: TokenStream, item: TokenStream) -> TokenStream {
    match rpc_api::expand(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}
