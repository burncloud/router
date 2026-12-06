#![deny(warnings)]

use core::future::Future;

use kernel::model::ModelId;
use relay_server::catalog::{RouteError, Routes};
use supply::errors::{CatalogError, CatalogRejection};
use supply::model::{ChannelId, ModelRoute};
use supply::ports::Catalog;

enum Listing {
    Listed(&'static str),
    Delisted,
}

struct Memory {
    entries: Vec<(&'static str, Listing)>,
    storage: bool,
}

impl Memory {
    fn new(entries: Vec<(&'static str, Listing)>) -> Self {
        Self {
            entries,
            storage: false,
        }
    }
}

impl Catalog for Memory {
    type Error = &'static str;

    fn lookup(
        &self,
        model: &ModelId,
    ) -> impl Future<Output = Result<ModelRoute, CatalogError<Self::Error>>> + Send {
        let outcome = if self.storage {
            Err(CatalogError::Storage("unavailable"))
        } else {
            match self
                .entries
                .iter()
                .find(|(name, _)| *name == model.0.as_str())
            {
                Some((_, Listing::Listed(channel))) => Ok(ModelRoute {
                    model: model.clone(),
                    channel: ChannelId((*channel).to_owned()),
                    upstream_model: model.clone(),
                }),
                Some((_, Listing::Delisted)) | None => {
                    Err(CatalogError::Rejected(CatalogRejection::UnknownModel))
                }
            }
        };
        core::future::ready(outcome)
    }
}

fn model(name: &str) -> ModelId {
    ModelId(name.to_owned())
}

#[tokio::test]
async fn listed_model_routes_to_its_channel() {
    let routes = Routes::new(Memory::new(vec![
        ("gpt-4o-mini", Listing::Listed("ch-openai")),
        ("qwen-max", Listing::Listed("ch-qwen")),
    ]));
    let route = routes.resolve(&model("gpt-4o-mini")).await.unwrap();
    assert_eq!(
        route,
        ModelRoute {
            model: model("gpt-4o-mini"),
            channel: ChannelId(String::from("ch-openai")),
            upstream_model: model("gpt-4o-mini"),
        }
    );
    let other = routes.resolve(&model("qwen-max")).await.unwrap();
    assert_eq!(other.channel, ChannelId(String::from("ch-qwen")));
}

#[tokio::test]
async fn unknown_model_is_rejected() {
    let routes = Routes::new(Memory::new(vec![(
        "gpt-4o-mini",
        Listing::Listed("ch-openai"),
    )]));
    for name in [
        "gpt-4o",
        "gpt-4o-mini-2024",
        "GPT-4o-mini",
        "",
        " gpt-4o-mini",
    ] {
        assert!(
            matches!(
                routes.resolve(&model(name)).await,
                Err(RouteError::UnknownModel)
            ),
            "{name}"
        );
    }
}

#[tokio::test]
async fn delisted_model_is_rejected() {
    let routes = Routes::new(Memory::new(vec![("gpt-4o-mini", Listing::Delisted)]));
    assert!(matches!(
        routes.resolve(&model("gpt-4o-mini")).await,
        Err(RouteError::UnknownModel)
    ));
}

#[tokio::test]
async fn catalog_failure_is_reported() {
    let mut memory = Memory::new(Vec::new());
    memory.storage = true;
    let routes = Routes::new(memory);
    assert!(matches!(
        routes.resolve(&model("gpt-4o-mini")).await,
        Err(RouteError::Storage("unavailable"))
    ));
}
