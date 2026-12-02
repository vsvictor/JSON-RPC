//! `rpc_api` on an inherent impl and on an inline module.
//!
//! Generated paths are `::json_rpc_server`, `::serde`, and `::schemars`.
//! This crate does not depend on those crates.

use proc_macro2::{Span, TokenStream};
use quote::{ToTokens, quote};
use syn::parse::Parser;
use syn::{
    Attribute, Fields, FnArg, Ident, ImplItem, ImplItemFn, Item, ItemEnum, ItemImpl, ItemStruct,
    Lit, LitStr, Meta, ReturnType, Token, Type, parse::ParseStream, spanned::Spanned,
};

const INHERENT: &str = "rpc_api expects an inherent impl";
const ARGUMENTS: &str = "rpc_api takes no arguments";
const ARGUMENTS_RPC: &str = "rpc_api takes no arguments: rpc.";
const RESERVED: &str = "method name must not start with rpc.";
const ONE_LIMIT: &str = "rpc accepts one limit";
const LIMIT_FIELD: &str = "limit requires a field name";
const LIMIT_UNARY: &str = "limit applies only to a unary method";
const ALREADY: &str = "register_methods is already defined on this impl";
const ALREADY_LIMITED: &str = "register_methods_limited is already defined on this impl";
const INLINE_MOD: &str = "#[rpc_api] needs an inline module: mod api { ... }";
const NO_PARAMS: &str = r#"#[rpc_api] found no #[params(method = "...", result = Type)] types"#;
const MARKER_TARGET: &str = "#[params] / #[result] apply to structs and enums only";
const ONE_MARKER: &str = "use one #[params] or #[result] per type";
const RESULT_ARGS: &str = "#[result] takes no arguments";
const NEED_METHOD: &str = r#"#[params] needs method = "...""#;
const NEED_RESULT: &str = "#[params] needs result = Type";
const PARAMS_KEYS: &str = "expected method, result, handler or alias";
const MODULE_KEYS: &str = r#"expected alias_prefix = "..." or trait_name = "...""#;
const BAD_HANDLER: &str = "handler is not a valid function name";
const BAD_TRAIT: &str = "trait_name is not a valid identifier";

pub(crate) fn expand(attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let item =
        syn::parse2::<Item>(item).map_err(|_| syn::Error::new(Span::call_site(), INHERENT))?;
    match item {
        Item::Impl(block) => {
            if !attr.is_empty() {
                return Err(arguments_error(&attr));
            }
            expand_impl(block)
        }
        Item::Mod(module) => expand_mod(attr, module),
        _ => Err(syn::Error::new(Span::call_site(), INHERENT)),
    }
}

fn arguments_error(attr: &TokenStream) -> syn::Error {
    let message = if attr.to_string().contains("rpc.") {
        ARGUMENTS_RPC
    } else {
        ARGUMENTS
    };
    syn::Error::new(Span::call_site(), message)
}

fn expand_impl(block: ItemImpl) -> syn::Result<TokenStream> {
    let ItemImpl {
        attrs,
        defaultness,
        unsafety,
        impl_token,
        generics,
        trait_,
        self_ty,
        items,
        ..
    } = block;
    if trait_.is_some() || !generics.params.is_empty() || generics.where_clause.is_some() {
        return Err(syn::Error::new(impl_token.span(), INHERENT));
    }

    let mut kept = Vec::new();
    let mut methods = Vec::new();
    let mut seen = Vec::new();
    let mut has_register = false;
    let mut has_limited = false;
    let mut any_limit = false;
    for item in items {
        let ImplItem::Fn(func) = item else {
            kept.push(item);
            continue;
        };
        if func.sig.ident == "register_methods" {
            has_register = true;
        } else if func.sig.ident == "register_methods_limited" {
            has_limited = true;
        }
        let (func, spec) = take_rpc(func)?;
        if let Some(spec) = spec {
            if spec.limit.is_some() {
                any_limit = true;
            }
            remember(&mut seen, &spec.name, spec.name_span)?;
            for (alias, span) in &spec.aliases {
                remember(&mut seen, alias, *span)?;
            }
            methods.push((spec, func.sig.ident.clone()));
        }
        kept.push(ImplItem::Fn(func));
    }
    if methods.is_empty() {
        return Err(syn::Error::new(
            impl_token.span(),
            "rpc_api requires at least one #[rpc] method",
        ));
    }
    if any_limit && has_limited {
        return Err(syn::Error::new(impl_token.span(), ALREADY_LIMITED));
    }
    if !any_limit && has_register {
        return Err(syn::Error::new(impl_token.span(), ALREADY));
    }

    let registrations = methods
        .iter()
        .map(|(spec, ident)| registration(spec, ident))
        .collect::<Vec<_>>();
    let entry = if any_limit {
        quote! {
            pub fn register_methods_limited(
                self: &::std::sync::Arc<Self>,
                server: &::json_rpc_server::RpcServer,
                limiter: &::std::sync::Arc<::json_rpc_server::RateLimiter>,
            ) -> ::std::result::Result<(), ::json_rpc_server::PluginError> {
                #(#registrations)*
                ::std::result::Result::Ok(())
            }
        }
    } else {
        quote! {
            pub fn register_methods(
                self: &::std::sync::Arc<Self>,
                server: &::json_rpc_server::RpcServer,
            ) -> ::std::result::Result<(), ::json_rpc_server::PluginError> {
                #(#registrations)*
                ::std::result::Result::Ok(())
            }
        }
    };
    Ok(quote! {
        #(#attrs)*
        #defaultness #unsafety impl #self_ty {
            #(#kept)*
            #entry
        }
    })
}

fn remember(seen: &mut Vec<String>, name: &str, span: Span) -> syn::Result<()> {
    if seen.iter().any(|existing| existing == name) {
        return Err(syn::Error::new(
            span,
            format!("duplicate method name `{name}`"),
        ));
    }
    seen.push(name.to_owned());
    Ok(())
}

fn take_rpc(mut func: ImplItemFn) -> syn::Result<(ImplItemFn, Option<MethodSpec>)> {
    let indexes: Vec<usize> = func
        .attrs
        .iter()
        .enumerate()
        .filter(|(_, attr)| attr.path().is_ident("rpc"))
        .map(|(index, _)| index)
        .collect();
    if indexes.is_empty() {
        return Ok((func, None));
    }
    if indexes.len() != 1 {
        return Err(syn::Error::new(
            func.sig.ident.span(),
            "expected one #[rpc] attribute",
        ));
    }
    let attr = func.attrs.remove(indexes[0]);
    let spec = method_spec(&func, &attr)?;
    Ok((func, Some(spec)))
}

struct MethodSpec {
    name: String,
    name_span: Span,
    kind: Kind,
    params: Type,
    aliases: Vec<(String, Span)>,
    limit: Option<String>,
}

enum Kind {
    Unary,
    Ack,
    Stream,
}

struct RpcFlags {
    name: String,
    name_span: Span,
    ack: bool,
    stream: bool,
    aliases: Vec<(String, Span)>,
    limit: Option<(String, Span)>,
}

impl syn::parse::Parse for RpcFlags {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut name = None;
        let mut name_span = Span::call_site();
        let mut ack = false;
        let mut stream = false;
        let mut aliases = Vec::new();
        let mut limit = None;
        if input.is_empty() {
            return Err(name_error(Span::call_site()));
        }
        while !input.is_empty() {
            let ident: Ident = input
                .parse()
                .map_err(|error| syn::Error::new(error.span(), "rpc requires a name literal"))?;
            if ident == "name" {
                let _: Token![=] = input.parse().map_err(|_| name_error(ident.span()))?;
                let lit: Lit = input.parse().map_err(|_| name_error(ident.span()))?;
                let Lit::Str(text) = lit else {
                    return Err(name_error(ident.span()));
                };
                if text.value().is_empty() {
                    return Err(syn::Error::new(
                        text.span(),
                        "rpc requires a non-empty name literal",
                    ));
                }
                if text.value().starts_with("rpc.") {
                    return Err(syn::Error::new(text.span(), RESERVED));
                }
                name = Some(text.value());
                name_span = text.span();
            } else if ident == "ack" {
                ack = true;
            } else if ident == "stream" {
                stream = true;
            } else if ident == "alias" {
                let _: Token![=] = input.parse().map_err(|_| {
                    syn::Error::new(ident.span(), "alias requires a string literal")
                })?;
                let lit: Lit = input.parse().map_err(|_| {
                    syn::Error::new(ident.span(), "alias requires a string literal")
                })?;
                let Lit::Str(text) = lit else {
                    return Err(syn::Error::new(
                        ident.span(),
                        "alias requires a string literal",
                    ));
                };
                if text.value().is_empty() {
                    return Err(syn::Error::new(
                        text.span(),
                        "alias requires a non-empty literal",
                    ));
                }
                if text.value().starts_with("rpc.") {
                    return Err(syn::Error::new(text.span(), RESERVED));
                }
                aliases.push((text.value(), text.span()));
            } else if ident == "limit" {
                if limit.is_some() {
                    return Err(syn::Error::new(ident.span(), ONE_LIMIT));
                }
                let _: Token![=] = input
                    .parse()
                    .map_err(|_| syn::Error::new(ident.span(), LIMIT_FIELD))?;
                let lit: Lit = input
                    .parse()
                    .map_err(|_| syn::Error::new(ident.span(), LIMIT_FIELD))?;
                let Lit::Str(text) = lit else {
                    return Err(syn::Error::new(ident.span(), LIMIT_FIELD));
                };
                if text.value().is_empty() {
                    return Err(syn::Error::new(text.span(), LIMIT_FIELD));
                }
                limit = Some((text.value(), text.span()));
            } else {
                return Err(name_error(ident.span()));
            }
            if input.peek(Token![,]) {
                input.parse::<Token![,]>()?;
            }
        }
        let Some(name) = name else {
            return Err(name_error(name_span));
        };
        Ok(Self {
            name,
            name_span,
            ack,
            stream,
            aliases,
            limit,
        })
    }
}

fn name_error(span: Span) -> syn::Error {
    syn::Error::new(span, "rpc requires a name literal")
}

fn parse_flags(attr: &Attribute) -> syn::Result<RpcFlags> {
    match &attr.meta {
        Meta::List(list) => syn::parse2(list.tokens.clone()),
        _ => Err(name_error(attr.span())),
    }
}

fn method_spec(func: &ImplItemFn, attr: &Attribute) -> syn::Result<MethodSpec> {
    let flags = parse_flags(attr)?;
    if func.sig.asyncness.is_none() || !shared_receiver(&func.sig) {
        return Err(syn::Error::new(
            func.sig.ident.span(),
            "rpc method must be an async fn with &self",
        ));
    }
    let inputs = typed_inputs(&func.sig)?;
    let (kind, params) = match (flags.ack, flags.stream) {
        (true, true) => {
            return Err(syn::Error::new(
                flags.name_span,
                "rpc cannot set ack and stream together",
            ));
        }
        (false, false) => {
            let params = only_params(&inputs, func)?;
            require_rpc_result(&func.sig)?;
            (Kind::Unary, params)
        }
        (true, false) => {
            let params = params_and_sink(&inputs, func, "AckSink")?;
            require_rpc_result(&func.sig)?;
            (Kind::Ack, params)
        }
        (false, true) => {
            let params = params_and_sink(&inputs, func, "StreamSink")?;
            require_unit(&func.sig)?;
            (Kind::Stream, params)
        }
    };
    if let Some((_, span)) = &flags.limit
        && !matches!(kind, Kind::Unary)
    {
        return Err(syn::Error::new(*span, LIMIT_UNARY));
    }
    Ok(MethodSpec {
        name: flags.name,
        name_span: flags.name_span,
        kind,
        params,
        aliases: flags.aliases,
        limit: flags.limit.map(|(field, _span)| field),
    })
}

fn shared_receiver(sig: &syn::Signature) -> bool {
    match sig.inputs.first() {
        Some(FnArg::Receiver(receiver)) => {
            receiver.reference.is_some()
                && receiver.mutability.is_none()
                && receiver.colon_token.is_none()
        }
        _ => false,
    }
}

fn typed_inputs(sig: &syn::Signature) -> syn::Result<Vec<Type>> {
    let mut types = Vec::new();
    for arg in sig.inputs.iter().skip(1) {
        match arg {
            FnArg::Typed(pat) => types.push((*pat.ty).clone()),
            FnArg::Receiver(receiver) => {
                return Err(syn::Error::new(
                    receiver.span(),
                    "rpc method must be an async fn with &self",
                ));
            }
        }
    }
    Ok(types)
}

fn only_params(inputs: &[Type], func: &ImplItemFn) -> syn::Result<Type> {
    if inputs.len() == 1 {
        Ok(inputs[0].clone())
    } else {
        Err(syn::Error::new(
            func.sig.ident.span(),
            "rpc method takes params and returns Result<R, RpcError>",
        ))
    }
}

fn params_and_sink(inputs: &[Type], func: &ImplItemFn, sink: &str) -> syn::Result<Type> {
    if inputs.len() != 2 {
        return Err(syn::Error::new(
            func.sig.ident.span(),
            format!("rpc method takes params and {sink}"),
        ));
    }
    require_segment(&inputs[1], sink)?;
    Ok(inputs[0].clone())
}

fn require_segment(ty: &Type, expected: &str) -> syn::Result<()> {
    let found = match ty {
        Type::Path(path) => path.path.segments.last().map(|segment| &segment.ident),
        _ => None,
    };
    if found.is_some_and(|ident| ident == expected) {
        Ok(())
    } else {
        Err(syn::Error::new(
            ty.span(),
            format!("expected the last path segment {expected}"),
        ))
    }
}

fn require_rpc_result(sig: &syn::Signature) -> syn::Result<()> {
    let ReturnType::Type(_, ty) = &sig.output else {
        return Err(result_error(sig.ident.span()));
    };
    let Type::Path(path) = ty.as_ref() else {
        return Err(result_error(ty.span()));
    };
    let Some(segment) = path.path.segments.last() else {
        return Err(result_error(ty.span()));
    };
    if segment.ident != "Result" {
        return Err(result_error(segment.ident.span()));
    }
    let syn::PathArguments::AngleBracketed(args) = &segment.arguments else {
        return Err(result_error(segment.ident.span()));
    };
    let types: Vec<&Type> = args
        .args
        .iter()
        .filter_map(|arg| match arg {
            syn::GenericArgument::Type(ty) => Some(ty),
            _ => None,
        })
        .collect();
    if types.len() == 2 && last_segment_is(types[1], "RpcError") {
        Ok(())
    } else {
        Err(result_error(ty.span()))
    }
}

fn last_segment_is(ty: &Type, expected: &str) -> bool {
    match ty {
        Type::Path(path) => path
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == expected),
        _ => false,
    }
}

fn result_error(span: Span) -> syn::Error {
    syn::Error::new(span, "rpc method returns Result<R, RpcError>")
}

fn require_unit(sig: &syn::Signature) -> syn::Result<()> {
    let unit = match &sig.output {
        ReturnType::Default => true,
        ReturnType::Type(_, ty) => {
            matches!(ty.as_ref(), Type::Tuple(tuple) if tuple.elems.is_empty())
        }
    };
    if unit {
        Ok(())
    } else {
        Err(syn::Error::new(
            sig.ident.span(),
            "stream method returns ()",
        ))
    }
}

fn registration(spec: &MethodSpec, method: &Ident) -> TokenStream {
    let name = &spec.name;
    let params = &spec.params;
    // The outer clone keeps the closure `Fn`. The inner clone moves into the future.
    let registered = if let Some(field) = &spec.limit {
        limited_registration(name, params, method, field)
    } else {
        match spec.kind {
            Kind::Unary => unary_registration(name, params, method),
            Kind::Ack => ack_registration(name, params, method),
            Kind::Stream => stream_registration(name, params, method),
        }
    };
    let aliases = spec.aliases.iter().map(|(alias, _span)| {
        quote! {
            server
                .alias(#name, #alias)
                .map_err(::json_rpc_server::PluginError::Registration)?;
        }
    });
    quote! {
        #registered
        #(#aliases)*
    }
}

fn unary_registration(name: &str, params: &Type, method: &Ident) -> TokenStream {
    quote! {
        server
            .register(#name, {
                let plugin = ::std::sync::Arc::clone(self);
                move |params: ::serde_json::Value| {
                    let plugin = ::std::sync::Arc::clone(&plugin);
                    async move {
                        let parsed: #params = match ::serde_json::from_value(params) {
                            ::std::result::Result::Ok(value) => value,
                            ::std::result::Result::Err(_error) => {
                                return ::std::result::Result::Err(
                                    ::json_rpc_server::RpcError::invalid_params(),
                                );
                            }
                        };
                        match plugin.#method(parsed).await {
                            ::std::result::Result::Ok(value) => {
                                match ::serde_json::to_value(value) {
                                    ::std::result::Result::Ok(json) => {
                                        ::std::result::Result::Ok(json)
                                    }
                                    ::std::result::Result::Err(_error) => {
                                        ::std::result::Result::Err(
                                            ::json_rpc_server::RpcError::internal_error(),
                                        )
                                    }
                                }
                            }
                            ::std::result::Result::Err(error) => {
                                ::std::result::Result::Err(error)
                            }
                        }
                    }
                }
            })
            .map_err(::json_rpc_server::PluginError::Registration)?;
    }
}

fn limited_registration(name: &str, params: &Type, method: &Ident, field: &str) -> TokenStream {
    quote! {
        server
            .register_with_limit(
                #name,
                ::std::sync::Arc::clone(limiter),
                |params: &::serde_json::Value| {
                    params.get(#field).and_then(|value| match value {
                        &::serde_json::Value::String(ref text) => {
                            ::std::option::Option::Some(::std::string::String::from(
                                text.as_str(),
                            ))
                        }
                        _ => ::std::option::Option::None,
                    })
                },
                {
                    let plugin = ::std::sync::Arc::clone(self);
                    move |params: ::serde_json::Value| {
                        let plugin = ::std::sync::Arc::clone(&plugin);
                        async move {
                            let parsed: #params = match ::serde_json::from_value(params) {
                                ::std::result::Result::Ok(value) => value,
                                ::std::result::Result::Err(_error) => {
                                    return ::std::result::Result::Err(
                                        ::json_rpc_server::RpcError::invalid_params(),
                                    );
                                }
                            };
                            match plugin.#method(parsed).await {
                                ::std::result::Result::Ok(value) => {
                                    match ::serde_json::to_value(value) {
                                        ::std::result::Result::Ok(json) => {
                                            ::std::result::Result::Ok(json)
                                        }
                                        ::std::result::Result::Err(_error) => {
                                            ::std::result::Result::Err(
                                                ::json_rpc_server::RpcError::internal_error(),
                                            )
                                        }
                                    }
                                }
                                ::std::result::Result::Err(error) => {
                                    ::std::result::Result::Err(error)
                                }
                            }
                        }
                    }
                },
            )
            .map_err(::json_rpc_server::PluginError::Registration)?;
    }
}

fn ack_registration(name: &str, params: &Type, method: &Ident) -> TokenStream {
    quote! {
        server
            .register_with_ack(#name, {
                let plugin = ::std::sync::Arc::clone(self);
                move |params: ::serde_json::Value, sink: ::json_rpc_server::AckSink| {
                    let plugin = ::std::sync::Arc::clone(&plugin);
                    async move {
                        let parsed: #params = match ::serde_json::from_value(params) {
                            ::std::result::Result::Ok(value) => value,
                            ::std::result::Result::Err(_error) => {
                                return ::std::result::Result::Err(
                                    ::json_rpc_server::RpcError::invalid_params(),
                                );
                            }
                        };
                        match plugin.#method(parsed, sink).await {
                            ::std::result::Result::Ok(value) => {
                                match ::serde_json::to_value(value) {
                                    ::std::result::Result::Ok(json) => {
                                        ::std::result::Result::Ok(json)
                                    }
                                    ::std::result::Result::Err(_error) => {
                                        ::std::result::Result::Err(
                                            ::json_rpc_server::RpcError::internal_error(),
                                        )
                                    }
                                }
                            }
                            ::std::result::Result::Err(error) => {
                                ::std::result::Result::Err(error)
                            }
                        }
                    }
                }
            })
            .map_err(::json_rpc_server::PluginError::Registration)?;
    }
}

fn stream_registration(name: &str, params: &Type, method: &Ident) -> TokenStream {
    quote! {
        server
            .register_stream(#name, {
                let plugin = ::std::sync::Arc::clone(self);
                move |params: ::serde_json::Value, sink: ::json_rpc_server::StreamSink| {
                    let plugin = ::std::sync::Arc::clone(&plugin);
                    async move {
                        let parsed: #params = match ::serde_json::from_value(params) {
                            ::std::result::Result::Ok(value) => value,
                            ::std::result::Result::Err(_error) => {
                                let _ignored = sink
                                    .reject(::json_rpc_server::RpcError::invalid_params())
                                    .await;
                                return;
                            }
                        };
                        plugin.#method(parsed, sink).await;
                    }
                }
            })
            .map_err(::json_rpc_server::PluginError::Registration)?;
    }
}

struct ModuleArgs {
    alias_prefix: Option<String>,
    trait_name: Option<String>,
}

fn parse_module_args(attr: TokenStream) -> syn::Result<ModuleArgs> {
    let mut args = ModuleArgs {
        alias_prefix: None,
        trait_name: None,
    };
    if attr.is_empty() {
        return Ok(args);
    }
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("alias_prefix") {
            let value: LitStr = meta.value()?.parse()?;
            args.alias_prefix = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("trait_name") {
            let value: LitStr = meta.value()?.parse()?;
            args.trait_name = Some(value.value());
            Ok(())
        } else {
            Err(meta.error(MODULE_KEYS))
        }
    });
    parser.parse2(attr)?;
    Ok(args)
}

fn expand_mod(attr: TokenStream, module: syn::ItemMod) -> syn::Result<TokenStream> {
    let args = parse_module_args(attr)?;
    let Some((_, body)) = module.content else {
        return Err(syn::Error::new(module.ident.span(), INLINE_MOD));
    };
    if args
        .alias_prefix
        .as_deref()
        .is_some_and(|prefix| prefix.starts_with("rpc."))
    {
        return Err(syn::Error::new(Span::call_site(), RESERVED));
    }

    let mut items = Vec::new();
    let mut contracts = Vec::new();
    for item in body {
        let (item, collected) = match item {
            Item::Struct(item) => rewrite_struct(item)?,
            Item::Enum(item) => rewrite_enum(item)?,
            other => {
                if let Some(attr) = marker_attr(&other) {
                    return Err(syn::Error::new(attr.span(), MARKER_TARGET));
                }
                (other, None)
            }
        };
        if let Some(collected) = collected {
            contracts.push(collected);
        }
        items.push(item);
    }
    let prepared = prepare_contracts(contracts, args.alias_prefix.as_deref())?;
    let trait_name = trait_ident(args.trait_name.as_deref())?;
    let generated = trait_tokens(&trait_name, &prepared);
    let (outer, inner) = split_attrs(module.attrs);
    let vis = module.vis;
    let unsafety = module.unsafety;
    let ident = module.ident;
    Ok(quote! {
        #(#outer)*
        #vis #unsafety mod #ident {
            #(#inner)*
            #(#items)*
            #generated
        }
    })
}

fn split_attrs(attrs: Vec<Attribute>) -> (Vec<Attribute>, Vec<Attribute>) {
    let mut outer = Vec::new();
    let mut inner = Vec::new();
    for attr in attrs {
        if matches!(attr.style, syn::AttrStyle::Inner(_)) {
            inner.push(attr);
        } else {
            outer.push(attr);
        }
    }
    (outer, inner)
}

enum DeriveKind {
    None,
    Params,
    Result,
}

struct ParamsAttr {
    method: String,
    method_span: Span,
    result: Type,
    handler: Option<String>,
    aliases: Vec<(String, Span)>,
}

struct Collected {
    attr: ParamsAttr,
    params_ty: Ident,
}

struct Prepared {
    spec: MethodSpec,
    handler: Ident,
    result: Type,
}

fn rewrite_struct(mut item: ItemStruct) -> syn::Result<(Item, Option<Collected>)> {
    let role = take_role(&mut item.attrs)?;
    let named = matches!(item.fields, Fields::Named(_));
    let (kind, collected) = split_role(role, item.ident.clone());
    apply_derives(&mut item.attrs, kind, named);
    Ok((Item::Struct(item), collected))
}

fn rewrite_enum(mut item: ItemEnum) -> syn::Result<(Item, Option<Collected>)> {
    let role = take_role(&mut item.attrs)?;
    let (kind, collected) = split_role(role, item.ident.clone());
    apply_derives(&mut item.attrs, kind, false);
    Ok((Item::Enum(item), collected))
}

enum Role {
    None,
    Params(Box<ParamsAttr>),
    Result,
}

fn split_role(role: Role, params_ty: Ident) -> (DeriveKind, Option<Collected>) {
    match role {
        Role::None => (DeriveKind::None, None),
        Role::Result => (DeriveKind::Result, None),
        Role::Params(attr) => (
            DeriveKind::Params,
            Some(Collected {
                attr: *attr,
                params_ty,
            }),
        ),
    }
}

fn take_role(attrs: &mut Vec<Attribute>) -> syn::Result<Role> {
    let marks: Vec<usize> = attrs
        .iter()
        .enumerate()
        .filter(|(_, attr)| is_marker(attr))
        .map(|(index, _)| index)
        .collect();
    if marks.len() > 1 {
        return Err(syn::Error::new(attrs[marks[1]].span(), ONE_MARKER));
    }
    if marks.is_empty() {
        return Ok(Role::None);
    }
    let attr = attrs.remove(marks[0]);
    if attr.path().is_ident("result") {
        if matches!(attr.meta, Meta::Path(_)) {
            Ok(Role::Result)
        } else {
            Err(syn::Error::new(attr.span(), RESULT_ARGS))
        }
    } else {
        Ok(Role::Params(Box::new(parse_params_attr(&attr)?)))
    }
}

fn is_marker(attr: &Attribute) -> bool {
    attr.path().is_ident("params") || attr.path().is_ident("result")
}

fn parse_params_attr(attr: &Attribute) -> syn::Result<ParamsAttr> {
    let mut method = None;
    let mut method_span = attr.span();
    let mut result = None;
    let mut handler = None;
    let mut aliases = Vec::new();
    let Meta::List(list) = &attr.meta else {
        return Err(syn::Error::new(attr.span(), NEED_METHOD));
    };
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("method") {
            let value: LitStr = meta.value()?.parse()?;
            method_span = value.span();
            method = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("result") {
            let value: Type = meta.value()?.parse()?;
            result = Some(value);
            Ok(())
        } else if meta.path.is_ident("handler") {
            let value: LitStr = meta.value()?.parse()?;
            handler = Some(value.value());
            Ok(())
        } else if meta.path.is_ident("alias") {
            let value: LitStr = meta.value()?.parse()?;
            aliases.push((value.value(), value.span()));
            Ok(())
        } else {
            Err(meta.error(PARAMS_KEYS))
        }
    });
    parser.parse2(list.tokens.clone())?;
    let Some(method) = method else {
        return Err(syn::Error::new(attr.span(), NEED_METHOD));
    };
    if method.is_empty() || method.starts_with("rpc.") {
        let message = if method.starts_with("rpc.") {
            RESERVED
        } else {
            NEED_METHOD
        };
        return Err(syn::Error::new(method_span, message));
    }
    let Some(result) = result else {
        return Err(syn::Error::new(attr.span(), NEED_RESULT));
    };
    for (alias, span) in &aliases {
        if alias.is_empty() {
            return Err(syn::Error::new(*span, "alias requires a non-empty literal"));
        }
        if alias.starts_with("rpc.") {
            return Err(syn::Error::new(*span, RESERVED));
        }
    }
    Ok(ParamsAttr {
        method,
        method_span,
        result,
        handler,
        aliases,
    })
}

fn apply_derives(attrs: &mut Vec<Attribute>, kind: DeriveKind, named: bool) {
    let derive: Attribute = match kind {
        DeriveKind::None => return,
        DeriveKind::Params => {
            syn::parse_quote!(#[derive(::serde::Deserialize, ::schemars::JsonSchema)])
        }
        DeriveKind::Result => syn::parse_quote!(#[derive(::serde::Serialize)]),
    };
    // The derive comes first so a serde helper on the type is not "used before
    // it is introduced".
    let rename = named && !has_rename_all(attrs);
    attrs.insert(0, derive);
    if rename {
        attrs.insert(1, syn::parse_quote!(#[serde(rename_all = "camelCase")]));
    }
}

fn has_rename_all(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("serde") && tokens_contain_rename_all(attr.to_token_stream())
    })
}

fn tokens_contain_rename_all(stream: TokenStream) -> bool {
    stream.into_iter().any(|token| match token {
        proc_macro2::TokenTree::Ident(ident) => ident == "rename_all",
        proc_macro2::TokenTree::Group(group) => tokens_contain_rename_all(group.stream()),
        proc_macro2::TokenTree::Punct(_) | proc_macro2::TokenTree::Literal(_) => false,
    })
}

fn marker_attr(item: &Item) -> Option<&Attribute> {
    item_attrs(item)?.iter().find(|attr| is_marker(attr))
}

fn item_attrs(item: &Item) -> Option<&[Attribute]> {
    Some(match item {
        Item::Const(item) => &item.attrs,
        Item::Enum(item) => &item.attrs,
        Item::ExternCrate(item) => &item.attrs,
        Item::Fn(item) => &item.attrs,
        Item::ForeignMod(item) => &item.attrs,
        Item::Impl(item) => &item.attrs,
        Item::Macro(item) => &item.attrs,
        Item::Mod(item) => &item.attrs,
        Item::Static(item) => &item.attrs,
        Item::Struct(item) => &item.attrs,
        Item::Trait(item) => &item.attrs,
        Item::TraitAlias(item) => &item.attrs,
        Item::Type(item) => &item.attrs,
        Item::Union(item) => &item.attrs,
        Item::Use(item) => &item.attrs,
        Item::Verbatim(_) => return None,
        _ => return None,
    })
}

fn prepare_contracts(
    contracts: Vec<Collected>,
    prefix: Option<&str>,
) -> syn::Result<Vec<Prepared>> {
    if contracts.is_empty() {
        return Err(syn::Error::new(Span::call_site(), NO_PARAMS));
    }
    let mut seen = Vec::new();
    let mut fn_seen = Vec::new();
    let mut prepared = Vec::new();
    for collected in contracts {
        let span = collected.attr.method_span;
        remember(&mut seen, &collected.attr.method, span)?;
        let mut aliases = Vec::new();
        if let Some(prefix) = prefix
            && !prefix.is_empty()
        {
            let combined = format!("{prefix}{}", collected.attr.method);
            if combined.starts_with("rpc.") {
                return Err(syn::Error::new(span, RESERVED));
            }
            remember(&mut seen, &combined, span)?;
            aliases.push((combined, span));
        }
        for (alias, alias_span) in collected.attr.aliases {
            remember(&mut seen, &alias, alias_span)?;
            aliases.push((alias, alias_span));
        }
        let handler = fn_ident(
            &collected.attr.method,
            collected.attr.handler.as_deref(),
            span,
        )?;
        if handler == "register_methods" || fn_seen.iter().any(|name| name == &handler) {
            return Err(syn::Error::new(
                span,
                format!("duplicate function name `{handler}`"),
            ));
        }
        fn_seen.push(handler.clone());
        let params_ident = collected.params_ty;
        prepared.push(Prepared {
            spec: MethodSpec {
                name: collected.attr.method,
                name_span: span,
                kind: Kind::Unary,
                params: syn::parse_quote!(#params_ident),
                aliases,
                limit: None,
            },
            handler,
            result: collected.attr.result,
        });
    }
    Ok(prepared)
}

fn fn_ident(method: &str, handler: Option<&str>, span: Span) -> syn::Result<Ident> {
    let raw = match handler {
        Some(handler) => handler.to_owned(),
        None => snake_case(method),
    };
    syn::parse_str::<Ident>(&raw).map_err(|_| syn::Error::new(span, BAD_HANDLER))
}

fn trait_ident(name: Option<&str>) -> syn::Result<Ident> {
    let raw = name.unwrap_or("Api");
    syn::parse_str::<Ident>(raw).map_err(|_| syn::Error::new(Span::call_site(), BAD_TRAIT))
}

fn snake_case(literal: &str) -> String {
    let chars: Vec<char> = literal.chars().collect();
    let mut out = String::new();
    for (index, ch) in chars.iter().copied().enumerate() {
        if ch == '.' || ch == '-' || ch == '_' {
            push_underscore(&mut out);
            continue;
        }
        if ch.is_uppercase() {
            let prev = index.checked_sub(1).and_then(|i| chars.get(i)).copied();
            let next = chars.get(index + 1).copied();
            let split = match prev {
                Some(prev) if prev.is_lowercase() || prev.is_ascii_digit() => true,
                Some(prev) if prev.is_uppercase() && next.is_some_and(char::is_lowercase) => true,
                _ => false,
            };
            if split {
                push_underscore(&mut out);
            }
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn push_underscore(out: &mut String) {
    if !out.is_empty() && !out.ends_with('_') {
        out.push('_');
    }
}

fn trait_tokens(name: &Ident, methods: &[Prepared]) -> TokenStream {
    let signatures = methods.iter().map(|method| {
        let handler = &method.handler;
        let params = &method.spec.params;
        let result = &method.result;
        // `async fn` in a trait does not promise `Send`, and return-type
        // notation is still experimental. This is the stable desugaring.
        // Implementations stay `async fn`.
        quote! {
            fn #handler(
                &self,
                params: #params,
            ) -> impl ::std::future::Future<
                Output = ::std::result::Result<#result, ::json_rpc_server::RpcError>,
            > + ::std::marker::Send;
        }
    });
    let registrations = methods
        .iter()
        .map(|method| registration(&method.spec, &method.handler));
    quote! {
        pub trait #name {
            #(#signatures)*

            fn register_methods(
                self: &::std::sync::Arc<Self>,
                server: &::json_rpc_server::RpcServer,
            ) -> ::std::result::Result<(), ::json_rpc_server::PluginError>
            where
                Self: ::std::marker::Send + ::std::marker::Sync + 'static,
            {
                #(#registrations)*
                ::std::result::Result::Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::{
        ALREADY, ALREADY_LIMITED, ARGUMENTS, ARGUMENTS_RPC, BAD_HANDLER, INLINE_MOD, LIMIT_UNARY,
        MARKER_TARGET, MODULE_KEYS, NEED_METHOD, NEED_RESULT, NO_PARAMS, ONE_LIMIT, ONE_MARKER,
        PARAMS_KEYS, RESERVED, RESULT_ARGS, expand, snake_case,
    };

    fn rendered(attr: proc_macro2::TokenStream, item: proc_macro2::TokenStream) -> String {
        expand(attr, item).expect("expand").to_string()
    }

    fn rejected(attr: proc_macro2::TokenStream, item: proc_macro2::TokenStream) -> String {
        expand(attr, item).expect_err("reject").to_string()
    }

    fn flat(text: &str) -> String {
        text.chars().filter(|ch| !ch.is_whitespace()).collect()
    }

    #[test]
    fn snakes_literals_into_function_names() {
        assert_eq!(snake_case("getShift"), "get_shift");
        assert_eq!(
            snake_case("tracking.sendLocation"),
            "tracking_send_location"
        );
        assert_eq!(snake_case("demo.add"), "demo_add");
        assert_eq!(snake_case("HTTPServer"), "http_server");
        let text = rendered(
            quote! {},
            quote! {
                mod api {
                    #[params(method = "getShift", result = i64)]
                    struct Shift { value: i64 }
                    #[params(method = "tracking.sendLocation", result = i64)]
                    struct Location { value: i64 }
                    #[params(method = "rename.me", result = i64, handler = "shift")]
                    struct Named { value: i64 }
                }
            },
        );
        assert!(text.contains("get_shift"), "{text}");
        assert!(text.contains("tracking_send_location"), "{text}");
        assert!(text.contains("fn shift"), "{text}");
    }

    #[test]
    fn limited_unary_registers_then_aliases() {
        let text = rendered(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.add", limit = "phone", alias = "demo.sum")]
                    async fn add(&self, params: Params) -> Result<i64, RpcError> { Ok(0) }
                    #[rpc(name = "demo.next")]
                    async fn next(&self, params: Params) -> Result<i64, RpcError> { Ok(0) }
                    #[rpc(name = "demo.note", ack, alias = "demo.note.also")]
                    async fn note(&self, params: Params, sink: AckSink) -> Result<i64, RpcError> {
                        Ok(0)
                    }
                    #[rpc(name = "demo.flag", stream, alias = "demo.flag.also")]
                    async fn flag(&self, params: Params, sink: StreamSink) {}
                }
            },
        );
        let collapsed = flat(&text);
        let limit_at = collapsed.find("register_with_limit(").expect("limit");
        let alias_at = collapsed.find(".alias(").expect("alias");
        assert!(limit_at < alias_at, "{text}");
        assert!(collapsed.contains("fnregister_methods_limited("), "{text}");
        assert!(!collapsed.contains("fnregister_methods("), "{text}");
        assert!(collapsed.contains(".register("), "{text}");
        assert!(collapsed.contains("register_with_ack("), "{text}");
        assert!(collapsed.contains("register_stream("), "{text}");
        assert!(!collapsed.contains("json_rpc_2"), "{text}");
    }

    #[test]
    fn block_without_limit_keeps_register_methods() {
        let text = rendered(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.add", alias = "demo.sum", alias = "demo.plus")]
                    async fn add(&self, params: Params) -> Result<i64, RpcError> { Ok(0) }
                }
            },
        );
        let collapsed = flat(&text);
        assert!(collapsed.contains("fnregister_methods("), "{text}");
        assert!(!collapsed.contains("register_methods_limited"), "{text}");
        assert!(!collapsed.contains("register_with_limit"), "{text}");
        assert_eq!(collapsed.matches(".alias(").count(), 2, "{text}");
    }

    #[test]
    fn module_emits_derives_trait_and_prefix_alias() {
        let text = rendered(
            quote! { alias_prefix = "ext.", trait_name = "HelloApi" },
            quote! {
                mod api {
                    #[params(method = "demo.add", result = Sum, alias = "demo.sum")]
                    struct AddParams { left_value: i64 }
                    #[result]
                    struct Sum { total_value: i64 }
                }
            },
        );
        assert!(text.contains("camelCase"), "{text}");
        assert!(text.contains("Deserialize"), "{text}");
        assert!(text.contains("JsonSchema"), "{text}");
        assert!(text.contains("Serialize"), "{text}");
        assert!(text.contains("ext.demo.add"), "{text}");
        assert!(text.contains("HelloApi"), "{text}");
        assert!(text.contains("demo_add"), "{text}");
        assert!(!text.contains("json_rpc_2"), "{text}");
        let collapsed = flat(&text);
        assert!(collapsed.contains("fnregister_methods("), "{text}");
        assert!(!collapsed.contains("register_methods_limited"), "{text}");
    }

    #[test]
    fn existing_rename_all_and_non_named_forms_stay() {
        let snake = rendered(
            quote! {},
            quote! {
                mod api {
                    #[params(method = "demo.left", result = i64)]
                    #[serde(rename_all = "snake_case")]
                    struct Left { left_value: i64 }
                }
            },
        );
        assert!(snake.contains("snake_case"), "{snake}");
        assert!(!snake.contains("camelCase"), "{snake}");

        let plain = rendered(
            quote! {},
            quote! {
                mod api {
                    #[params(method = "demo.kind", result = i64)]
                    enum Kind { Left, Right }
                    #[params(method = "demo.pair", result = i64)]
                    struct Pair(i64, i64);
                    #[result]
                    enum Status { Ok }
                }
            },
        );
        assert!(!plain.contains("camelCase"), "{plain}");
        assert!(plain.contains("Deserialize"), "{plain}");
        assert!(plain.contains("Serialize"), "{plain}");
    }

    #[test]
    fn impl_errors_name_the_constraint() {
        let reserved = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "rpc.ping")]
                    async fn ping(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                }
            },
        );
        assert_eq!(reserved, RESERVED);

        let alias = rejected(
            quote! { alias_prefix = "rpc." },
            quote! {
                impl Demo {
                    #[rpc(name = "ping")]
                    async fn ping(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                }
            },
        );
        assert_eq!(alias, ARGUMENTS_RPC);

        let other = rejected(
            quote! { trait_name = "Api" },
            quote! {
                impl Demo {
                    #[rpc(name = "ping")]
                    async fn ping(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                }
            },
        );
        assert_eq!(other, ARGUMENTS);

        let duplicate = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.add", alias = "demo.sum")]
                    async fn left(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                    #[rpc(name = "demo.sum")]
                    async fn right(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                }
            },
        );
        assert_eq!(duplicate, "duplicate method name `demo.sum`");

        let second_limit = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.add", limit = "phone", limit = "other")]
                    async fn add(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                }
            },
        );
        assert_eq!(second_limit, ONE_LIMIT);

        let ack_limit = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.note", ack, limit = "phone")]
                    async fn note(&self, params: Params, sink: AckSink) -> Result<(), RpcError> {
                        Ok(())
                    }
                }
            },
        );
        assert_eq!(ack_limit, LIMIT_UNARY);

        let stream_limit = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.flag", stream, limit = "phone")]
                    async fn flag(&self, params: Params, sink: StreamSink) {}
                }
            },
        );
        assert_eq!(stream_limit, LIMIT_UNARY);

        let combined = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.add", ack, stream)]
                    async fn both(&self, params: Params, sink: Sink) -> Result<(), RpcError> {
                        Ok(())
                    }
                }
            },
        );
        assert!(combined.contains("ack"), "{combined}");
        assert!(combined.contains("stream"), "{combined}");

        let defined = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.add")]
                    async fn add(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                    fn register_methods(&self) {}
                }
            },
        );
        assert_eq!(defined, ALREADY);

        let defined_limited = rejected(
            quote! {},
            quote! {
                impl Demo {
                    #[rpc(name = "demo.add", limit = "phone")]
                    async fn add(&self, params: Params) -> Result<(), RpcError> { Ok(()) }
                    fn register_methods_limited(&self) {}
                }
            },
        );
        assert_eq!(defined_limited, ALREADY_LIMITED);
    }

    #[test]
    fn module_errors_name_the_constraint() {
        assert_eq!(rejected(quote! {}, quote! { mod api; }), INLINE_MOD);
        assert_eq!(
            rejected(quote! {}, quote! { mod api { struct Foo { a: i64 } } }),
            NO_PARAMS
        );
        assert_eq!(
            rejected(
                quote! { alias_prefix = "rpc." },
                quote! {
                    mod api {
                        #[params(method = "demo.add", result = i64)]
                        struct Add { left: i64 }
                    }
                },
            ),
            RESERVED
        );
        assert_eq!(
            rejected(
                quote! { limit = "phone" },
                quote! {
                    mod api {
                        #[params(method = "demo.add", result = i64)]
                        struct Add { left: i64 }
                    }
                },
            ),
            MODULE_KEYS
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(result = i64)]
                        struct Add { left: i64 }
                    }
                },
            ),
            NEED_METHOD
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(method = "demo.add")]
                        struct Add { left: i64 }
                    }
                },
            ),
            NEED_RESULT
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(method = "demo.add", result = i64, limit = "phone")]
                        struct Add { left: i64 }
                    }
                },
            ),
            PARAMS_KEYS
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[result(method = "x")]
                        struct Sum { value: i64 }
                        #[params(method = "demo.add", result = i64)]
                        struct Add { left: i64 }
                    }
                },
            ),
            RESULT_ARGS
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(method = "demo.add", result = i64)]
                        #[result]
                        struct Add { left: i64 }
                    }
                },
            ),
            ONE_MARKER
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(method = "demo.add", result = i64)]
                        fn demo() {}
                    }
                },
            ),
            MARKER_TARGET
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(method = "rpc.ping", result = i64)]
                        struct Ping { value: i64 }
                    }
                },
            ),
            RESERVED
        );
        assert_eq!(
            rejected(
                quote! { alias_prefix = "rpc" },
                quote! {
                    mod api {
                        #[params(method = ".add", result = i64)]
                        struct Add { left: i64 }
                    }
                },
            ),
            RESERVED
        );
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(method = "...", result = i64)]
                        struct Blank { value: i64 }
                    }
                },
            ),
            BAD_HANDLER
        );
        let duplicate_fn = rejected(
            quote! {},
            quote! {
                mod api {
                    #[params(method = "getShift", result = i64)]
                    struct Shift { value: i64 }
                    #[params(method = "get_shift", result = i64)]
                    struct Other { value: i64 }
                }
            },
        );
        assert_eq!(duplicate_fn, "duplicate function name `get_shift`");
        assert_eq!(
            rejected(
                quote! {},
                quote! {
                    mod api {
                        #[params(method = "demo.add", result = i64, alias = "demo.add")]
                        struct Add { left: i64 }
                    }
                },
            ),
            "duplicate method name `demo.add`",
        );
    }
}
