//! Derive `FromSettings` for a struct with named fields.
//!
//! Generated paths are `::json_rpc_server`. This crate does not depend on the server.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{
    Attribute, Data, DeriveInput, Expr, Fields, GenericArgument, LitStr, PathArguments, Type,
    ext::IdentExt, spanned::Spanned,
};

const STRUCT_ONLY: &str = "FromSettings can only be derived for structs";
const NAMED_FIELDS: &str = "FromSettings needs a struct with named fields";
const PREFIX_KEY: &str = "expected prefix = \"...\"";
const SETTING_KEYS: &str = "expected key, default, min, with, nested, port, secs or millis";
const OPTION_DEFAULT: &str = "Option fields cannot have a default";
const DURATION_MODE: &str = "Duration fields need secs or millis and a default";
const DURATION_DEFAULT: &str = "`secs` / `millis` need a `default`";
const PORT_DEFAULT: &str = "`port` needs a `default`";

pub(crate) fn expand(input: TokenStream) -> syn::Result<TokenStream> {
    let input: DeriveInput = syn::parse2(input)?;
    let fields = named_fields(&input)?;
    let prefix = container_prefix(&input.attrs)?;
    let mut inits = Vec::new();
    for field in fields {
        let attr = field_attr(&field.attrs)?;
        let ident = field
            .ident
            .clone()
            .ok_or_else(|| syn::Error::new(field.span(), NAMED_FIELDS))?;
        let key = field_key(&prefix, &ident, attr.key.as_deref());
        let expr = field_expr(&field, &attr, &key)?;
        inits.push(quote! { #ident: #expr });
    }

    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    Ok(quote! {
        impl #impl_generics ::json_rpc_server::FromSettings for #name #ty_generics #where_clause {
            fn from_settings(
                settings: &::json_rpc_server::Settings<'_>,
            ) -> ::std::result::Result<Self, ::json_rpc_server::SettingsError> {
                ::std::result::Result::Ok(Self {
                    #(#inits,)*
                })
            }
        }
    })
}

fn named_fields(
    input: &DeriveInput,
) -> syn::Result<syn::punctuated::Punctuated<syn::Field, syn::Token![,]>> {
    match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => Ok(fields.named.clone()),
            Fields::Unnamed(_) | Fields::Unit => {
                Err(syn::Error::new(input.ident.span(), NAMED_FIELDS))
            }
        },
        Data::Enum(_) | Data::Union(_) => Err(syn::Error::new(input.ident.span(), STRUCT_ONLY)),
    }
}

fn container_prefix(attrs: &[Attribute]) -> syn::Result<String> {
    let mut prefix = String::new();
    for attr in attrs {
        if !attr.path().is_ident("settings") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("prefix") {
                let value: LitStr = meta.value()?.parse()?;
                prefix = value.value();
                Ok(())
            } else {
                Err(meta.error(PREFIX_KEY))
            }
        })?;
    }
    Ok(prefix)
}

#[derive(Default)]
struct FieldAttr {
    key: Option<String>,
    default: Option<Expr>,
    min: Option<Expr>,
    with: Option<Expr>,
    nested: bool,
    port: bool,
    secs: bool,
    millis: bool,
}

fn field_attr(attrs: &[Attribute]) -> syn::Result<FieldAttr> {
    let mut parsed = FieldAttr::default();
    for attr in attrs {
        if !attr.path().is_ident("setting") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("key") {
                let value: LitStr = meta.value()?.parse()?;
                parsed.key = Some(value.value());
            } else if meta.path.is_ident("default") {
                parsed.default = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("min") {
                parsed.min = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("with") {
                parsed.with = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("nested") {
                parsed.nested = true;
            } else if meta.path.is_ident("port") {
                parsed.port = true;
            } else if meta.path.is_ident("secs") {
                parsed.secs = true;
            } else if meta.path.is_ident("millis") {
                parsed.millis = true;
            } else {
                return Err(meta.error(SETTING_KEYS));
            }
            Ok(())
        })?;
    }
    Ok(parsed)
}

fn field_key(prefix: &str, ident: &syn::Ident, custom: Option<&str>) -> String {
    if let Some(custom) = custom {
        return custom.to_owned();
    }
    let name = ident.unraw().to_string();
    format!("{prefix}{}", name.to_uppercase())
}

fn field_expr(field: &syn::Field, attr: &FieldAttr, key: &str) -> syn::Result<TokenStream> {
    if option_inner(&field.ty).is_some() && attr.default.is_some() {
        return Err(syn::Error::new(field.ty.span(), OPTION_DEFAULT));
    }

    // `with` and `nested` replace the type's reader. Duration and port are
    // explicit modes. A plain `String` keeps its text; other `FromStr` values
    // are trimmed.
    let read = if let Some(expr) = &attr.with {
        quote! { (#expr)(settings)? }
    } else if attr.nested {
        let ty = &field.ty;
        quote! { <#ty as ::json_rpc_server::FromSettings>::from_settings(settings)? }
    } else if is_duration(&field.ty) || attr.secs || attr.millis {
        duration_expr(field, attr, key)?
    } else if attr.port {
        port_expr(field, attr, key)?
    } else if let Some(inner) = option_inner(&field.ty) {
        if is_string(inner) {
            quote! { settings.get(#key).map(::std::string::String::from) }
        } else {
            quote! { settings.parse(#key)? }
        }
    } else if is_string(&field.ty) {
        if let Some(default) = &attr.default {
            quote! {
                match settings.get(#key) {
                    ::std::option::Option::Some(value) => ::std::string::String::from(value),
                    ::std::option::Option::None => ::std::string::String::from(#default),
                }
            }
        } else {
            quote! { settings.required(#key)? }
        }
    } else if let Some(default) = &attr.default {
        quote! { settings.parse_or(#key, #default)? }
    } else {
        quote! { settings.parse_required(#key)? }
    };

    Ok(match &attr.min {
        Some(bound) => quote! { ::std::cmp::Ord::max(#read, #bound) },
        None => read,
    })
}

fn duration_expr(field: &syn::Field, attr: &FieldAttr, key: &str) -> syn::Result<TokenStream> {
    if attr.secs == attr.millis {
        return Err(syn::Error::new(field.ty.span(), DURATION_MODE));
    }
    let Some(default) = &attr.default else {
        return Err(syn::Error::new(field.ty.span(), DURATION_DEFAULT));
    };
    if attr.secs {
        Ok(quote! { settings.duration_secs(#key, #default)? })
    } else {
        Ok(quote! { settings.duration_millis(#key, #default)? })
    }
}

fn port_expr(field: &syn::Field, attr: &FieldAttr, key: &str) -> syn::Result<TokenStream> {
    let Some(default) = &attr.default else {
        return Err(syn::Error::new(field.ty.span(), PORT_DEFAULT));
    };
    Ok(quote! { settings.port(#key, #default)? })
}

fn is_string(ty: &Type) -> bool {
    leaf_is(ty, "String") && (is_path(ty, &["String"]) || is_path(ty, &["std", "string", "String"]))
}

fn is_duration(ty: &Type) -> bool {
    leaf_is(ty, "Duration")
        && (is_path(ty, &["Duration"]) || is_path(ty, &["std", "time", "Duration"]))
}

fn option_inner(ty: &Type) -> Option<&Type> {
    if !leaf_is(ty, "Option") {
        return None;
    }
    if !is_path(ty, &["Option"]) && !is_path(ty, &["std", "option", "Option"]) {
        return None;
    }
    let Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    if args.args.len() != 1 {
        return None;
    }
    match &args.args[0] {
        GenericArgument::Type(inner) => Some(inner),
        _ => None,
    }
}

fn leaf_is(ty: &Type, name: &str) -> bool {
    let Type::Path(path) = ty else {
        return false;
    };
    if path.qself.is_some() {
        return false;
    }
    let Some(segment) = path.path.segments.last() else {
        return false;
    };
    segment.ident == name
}

fn is_path(ty: &Type, expected: &[&str]) -> bool {
    let Type::Path(path) = ty else {
        return false;
    };
    if path.qself.is_some() || path.path.segments.len() != expected.len() {
        return false;
    }
    path.path
        .segments
        .iter()
        .zip(expected)
        .all(|(segment, name)| segment.ident == *name)
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::expand;

    fn assert_reject(input: proc_macro2::TokenStream, message: &str) {
        let error = expand(input).expect_err("expected a derive error");
        let text = error.to_string();
        assert!(text.contains(message), "message {message:?} not in {text}");
    }

    #[test]
    fn rejects_forms_that_are_not_named_structs() {
        assert_reject(quote! { enum Demo { A } }, super::STRUCT_ONLY);
        assert_reject(quote! { union Demo { a: u32 } }, super::STRUCT_ONLY);
        assert_reject(quote! { struct Demo(u32); }, super::NAMED_FIELDS);
        assert_reject(quote! { struct Demo; }, super::NAMED_FIELDS);
    }

    #[test]
    fn rejects_unknown_attribute_keys_and_missing_modes() {
        assert_reject(
            quote! {
                #[settings(root = "X")]
                struct Demo { name: String }
            },
            super::PREFIX_KEY,
        );
        assert_reject(
            quote! {
                struct Demo {
                    #[setting(name = "X")]
                    name: String,
                }
            },
            super::SETTING_KEYS,
        );
        assert_reject(
            quote! {
                struct Demo {
                    #[setting(default = 1)]
                    value: Option<u8>,
                }
            },
            super::OPTION_DEFAULT,
        );
        assert_reject(
            quote! {
                struct Demo {
                    #[setting(default = "x")]
                    value: Option<String>,
                }
            },
            super::OPTION_DEFAULT,
        );
        assert_reject(
            quote! {
                struct Demo { wait: std::time::Duration }
            },
            super::DURATION_MODE,
        );
        assert_reject(
            quote! {
                struct Demo {
                    #[setting(secs)]
                    wait: std::time::Duration,
                }
            },
            super::DURATION_DEFAULT,
        );
        assert_reject(
            quote! {
                struct Demo {
                    #[setting(millis)]
                    wait: std::time::Duration,
                }
            },
            super::DURATION_DEFAULT,
        );
        assert_reject(
            quote! {
                struct Demo {
                    #[setting(port)]
                    port: u16,
                }
            },
            super::PORT_DEFAULT,
        );
    }

    #[test]
    fn expansion_uses_the_server_crate_and_the_field_key_rules() {
        let tokens = expand(quote! {
            #[settings(prefix = "HELLO_")]
            struct Demo {
                greeting: String,
                #[setting(key = "EXACT")]
                custom: String,
                #[setting(default = "hi")]
                label: String,
                #[setting(secs, default = 1)]
                wait: std::time::Duration,
                #[setting(millis, default = 1)]
                tick: std::time::Duration,
                #[setting(port, default = 1)]
                port: u16,
                maybe: Option<u8>,
                #[setting(min = 1, default = 0)]
                floor: u8,
                #[setting(nested)]
                inner: Inner,
                #[setting(with = read_flag)]
                flag: bool,
            }
        })
        .expect("named struct expands");
        let text = tokens.to_string();
        assert!(text.contains("json_rpc_server"));
        assert!(!text.contains("json_rpc_2"));
        assert!(text.contains("HELLO_GREETING"));
        assert!(text.contains("EXACT"));
        assert!(!text.contains("HELLO_EXACT"));
        assert!(!text.contains("HELLO_CUSTOM"));
        assert!(text.contains("duration_secs"));
        assert!(text.contains("duration_millis"));
        assert!(text.contains("port"));
        assert!(text.contains("parse"));
        assert!(text.contains("Ord"));
        assert!(text.contains("from_settings"));
        assert!(text.contains("read_flag"));
    }
}
