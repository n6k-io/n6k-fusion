//! What an agent may ask over a client's socket: who it is, and the docs and prompts of perms.yml.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Arc;

use n6k_fusion_common::context::Context;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, GetPromptRequestParams, GetPromptResponse,
    GetPromptResult, Implementation, ListPromptsResult, ListResourcesResult, ListToolsResult, PaginatedRequestParams,
    Prompt, PromptArgument, PromptMessage, ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult,
    Resource, ResourceContents, Role, ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::{RequestContext, RxJsonRpcMessage, TxJsonRpcMessage};
use rmcp::transport::Transport;
use rmcp::{ErrorData, RoleServer, ServerHandler, serve_server};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc::{Receiver, Sender, channel, error::SendError};
use tokio::task::JoinHandle;
use tracing::debug;

use crate::catalogs::AllDocs;
use crate::config::perms::{Docs, TableDocs};

const MARKDOWN: &str = "text/markdown";
const JSON: &str = "application/json";

pub struct Server {
    whoami: String,
    docs: AllDocs,
    resources: Vec<(Resource, String)>,
}

impl Server {
    pub fn new(auth: &str, context: &Context, docs: AllDocs) -> Self {
        let claims: Map<String, Value> = context.iter().map(|(name, value)| (name.clone(), json_of(value))).collect();
        let whoami = match claims.is_empty() {
            true => json!({ "auth": auth }),
            false => json!({ "auth": auth, "claims": claims }),
        };
        let documented = docs.iter().filter(|(_, docs)| **docs != Docs::default());
        let resources = documented.flat_map(|(name, docs)| resources(name, docs)).collect();
        Self { whoami: whoami.to_string(), docs, resources }
    }
}

fn json_of(value: &rmpv::Value) -> Value {
    match value {
        rmpv::Value::String(text) => json!(text.as_str()),
        rmpv::Value::Integer(number) => number.as_i64().map_or(Value::Null, |number| json!(number)),
        rmpv::Value::F64(number) => json!(number),
        rmpv::Value::Boolean(is) => json!(is),
        _ => Value::Null,
    }
}

fn resources(name: &str, docs: &Docs) -> Vec<(Resource, String)> {
    let escaped = |text: &str| utf8_percent_encode(text, NON_ALPHANUMERIC).to_string();
    let uri = format!("n6k://docs/{}", escaped(name));
    let resource = |uri: String, name: String, mime: &str, description: String| {
        Resource::new(uri, name).with_mime_type(mime).with_description(description)
    };
    let all = format!("Catalog {name}: description, hints, and per-table docs");
    let json = serde_json::to_string(docs).unwrap_or_default();
    let mut resources = vec![
        (resource(uri.clone(), name.to_owned(), MARKDOWN, all), catalog_markdown(name, docs)),
        (
            resource(
                format!("{uri}?format=json"),
                format!("{name}.json"),
                JSON,
                format!("Catalog {name} docs as JSON"),
            ),
            json,
        ),
    ];
    resources.extend(docs.tables.iter().map(|(table, docs)| {
        let mut text = String::new();
        table_markdown(&mut text, table, docs);
        let description = format!("Table {table} of catalog {name}");
        (resource(format!("{uri}/{}", escaped(table)), format!("{name}.{table}"), MARKDOWN, description), text)
    }));
    resources
}

fn catalog_markdown(name: &str, docs: &Docs) -> String {
    let mut out = format!("# {name}\n");
    if !docs.description.is_empty() {
        let _ = writeln!(out, "\n{}", docs.description);
    }
    if !docs.hints.is_empty() {
        let _ = writeln!(out, "\n## Hints\n\n{}", docs.hints.trim_end());
    }
    for (table, docs) in &docs.tables {
        out.push('\n');
        table_markdown(&mut out, table, docs);
    }
    out
}

fn table_markdown(out: &mut String, name: &str, docs: &TableDocs) {
    let _ = writeln!(out, "## {name}");
    for text in [&docs.description, &docs.hints] {
        if !text.is_empty() {
            let _ = writeln!(out, "\n{}", text.trim_end());
        }
    }
    if !docs.columns.is_empty() {
        out.push_str("\nColumns:\n\n");
        for (column, text) in &docs.columns {
            let _ = writeln!(out, "- {column}: {text}");
        }
    }
    if !docs.examples.is_empty() {
        out.push_str("\nExamples:\n\n```sql\n");
        for example in &docs.examples {
            let _ = writeln!(out, "{}", example.trim_end());
        }
        out.push_str("```\n");
    }
}

impl ServerHandler for Server {
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder().enable_tools().enable_resources().enable_prompts().build();
        ServerConfig::new(capabilities).with_server_info(Implementation::new("n6k-fusion", env!("CARGO_PKG_VERSION")))
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let mut schema = Map::new();
        schema.insert("type".to_owned(), json!("object"));
        let description = "How this connection authenticated (none, api_key, or oidc) and, for oidc, the scalar JWT \
                           claims perms.yml sees as $name.";
        let whoami = Tool::new("whoami", description, Arc::new(schema));
        Ok(ListToolsResult::with_all_items(vec![whoami.with_annotations(ToolAnnotations::new().read_only(true))]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if request.name != "whoami" {
            return Err(ErrorData::invalid_params(format!("there is no tool {:?}", request.name), None));
        }
        Ok(CallToolResult::success(vec![ContentBlock::text(&self.whoami)]).into())
    }

    async fn list_resources(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        Ok(ListResourcesResult::with_all_items(self.resources.iter().map(|(resource, _)| resource.clone()).collect()))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let found = self.resources.iter().find(|(resource, _)| resource.uri == request.uri);
        let (resource, text) =
            found.ok_or_else(|| ErrorData::resource_not_found(format!("there is no {}", request.uri), None))?;
        let contents =
            ResourceContents::text(text, &request.uri).with_mime_type(resource.mime_type.clone().unwrap_or_default());
        Ok(ReadResourceResult::new(vec![contents]).into())
    }

    async fn list_prompts(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, ErrorData> {
        let prompts = self.docs.iter().flat_map(|(catalog, docs)| {
            docs.prompts.iter().map(move |(name, prompt)| {
                let arguments = prompt.args.iter().map(|(name, argument)| {
                    let listed = PromptArgument::new(name).with_required(argument.required);
                    match argument.description.as_str() {
                        "" => listed,
                        description => listed.with_description(description),
                    }
                });
                let description = Some(prompt.description.as_str()).filter(|text| !text.is_empty());
                Prompt::new(format!("{catalog}_{name}"), description, Some(arguments.collect()))
            })
        });
        Ok(ListPromptsResult::with_all_items(prompts.collect()))
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, ErrorData> {
        let mut prompts = self.docs.iter().flat_map(|(catalog, docs)| {
            docs.prompts.iter().map(move |(name, prompt)| (format!("{catalog}_{name}"), prompt))
        });
        let (_, prompt) = prompts
            .find(|(name, _)| *name == request.name)
            .ok_or_else(|| ErrorData::invalid_params(format!("there is no prompt {:?}", request.name), None))?;
        let given = request.arguments.unwrap_or_default().into_iter().map(|(name, value)| match value {
            Value::String(text) => (name, text),
            value => (name, value.to_string()),
        });
        let text =
            prompt.render(&given.collect::<BTreeMap<_, _>>()).map_err(|why| ErrorData::invalid_params(why, None))?;
        let result = GetPromptResult::new(vec![PromptMessage::new_text(Role::User, text)]);
        Ok(result.with_description(prompt.description.as_str()).into())
    }
}

struct Texts {
    received: Receiver<String>,
    answers: Sender<String>,
}

impl Transport<RoleServer> for Texts {
    type Error = SendError<String>;

    fn send(
        &mut self,
        message: TxJsonRpcMessage<RoleServer>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let answers = self.answers.clone();
        async move { answers.send(serde_json::to_string(&message).expect("a message is JSON")).await }
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleServer>> {
        loop {
            match serde_json::from_str(&self.received.recv().await?) {
                Ok(message) => return Some(message),
                Err(why) => debug!("a text frame is not an MCP message: {why}"),
            }
        }
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

pub struct Session {
    sender: Sender<String>,
    task: JoinHandle<()>,
}

impl Session {
    pub fn start(server: Server, answers: Sender<String>, waiting: usize) -> Self {
        let (sender, received) = channel(waiting);
        let task = tokio::spawn(async move {
            match serve_server(server, Texts { received, answers }).await {
                Ok(running) => drop(running.waiting().await),
                Err(why) => debug!("an MCP session did not start: {why}"),
            }
        });
        Self { sender, task }
    }

    /// `false` if too many wait already.
    pub fn take(&self, text: String) -> bool {
        !matches!(self.sender.try_send(text), Err(tokio::sync::mpsc::error::TrySendError::Full(_)))
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.task.abort();
    }
}
