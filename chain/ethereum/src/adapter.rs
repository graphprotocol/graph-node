use anyhow::Error;
use async_trait::async_trait;
use graph::abi;
use graph::blockchain::ChainIdentifier;
use graph::components::ethereum::AnyBlock;
use graph::components::subgraph::MappingError;
use graph::data::store::ethereum::call;
use graph::data_source::common::ContractCall;
use graph::firehose::CallToFilter;
use graph::firehose::CombinedFilter;
use graph::firehose::LogFilter;
use graph::prelude::alloy::primitives::keccak256;
use graph::prelude::alloy::primitives::{Address, B256};
use graph::prelude::alloy::rpc::types::Log;
use graph::prelude::alloy::transports::{RpcError, TransportErrorKind};
use itertools::Itertools;
use prost::Message;
use prost_types::Any;
use std::cmp;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::Hash;
use thiserror::Error;

use graph::prelude::*;
use graph::{
    blockchain as bc,
    components::metrics::{CounterVec, GaugeVec, HistogramVec},
    petgraph::{self, graphmap::GraphMap},
};

use graph::blockchain::BlockPtr;

const COMBINED_FILTER_TYPE_URL: &str =
    "type.googleapis.com/sf.ethereum.transform.v1.CombinedFilter";

use crate::capabilities::NodeCapabilities;
use crate::data_source::{BlockHandlerFilter, DataSource};
use crate::{Chain, ENV_VARS, Mapping};

pub type EventSignature = B256;
pub type FunctionSelector = [u8; 4];

/// `EventSignatureWithTopics` is used to match events with
/// indexed arguments when they are defined in the subgraph
/// manifest.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct EventSignatureWithTopics {
    pub address: Option<Address>,
    pub signature: B256,
    pub topic1: Option<Vec<B256>>,
    pub topic2: Option<Vec<B256>>,
    pub topic3: Option<Vec<B256>>,
}

impl EventSignatureWithTopics {
    pub fn new(
        address: Option<Address>,
        signature: B256,
        topic1: Option<Vec<B256>>,
        topic2: Option<Vec<B256>>,
        topic3: Option<Vec<B256>>,
    ) -> Self {
        EventSignatureWithTopics {
            address,
            signature,
            topic1,
            topic2,
            topic3,
        }
    }

    /// Checks if an event matches the `EventSignatureWithTopics`
    /// If self.address is None, it's considered a wildcard match.
    /// Otherwise, it must match the provided address.
    /// It must also match the topics if they are Some
    pub fn matches(&self, address: Option<&Address>, sig: B256, topics: &[B256]) -> bool {
        // If self.address is None, it's considered a wildcard match. Otherwise, it must match the provided address.
        let address_matches = match self.address {
            Some(ref self_addr) => address == Some(self_addr),
            None => true, // self.address is None, so it matches any address.
        };

        address_matches
            && self.signature == sig
            && self
                .topic1
                .as_ref()
                .is_none_or(|t1| topics.get(1).is_some_and(|topic| t1.contains(topic)))
            && self
                .topic2
                .as_ref()
                .is_none_or(|t2| topics.get(2).is_some_and(|topic| t2.contains(topic)))
            && self
                .topic3
                .as_ref()
                .is_none_or(|t3| topics.get(3).is_some_and(|topic| t3.contains(topic)))
    }
}

#[derive(Error, Debug)]
pub enum EthereumRpcError {
    #[error("call error: {0}")]
    AlloyError(RpcError<TransportErrorKind>),
    #[error("ethereum node took too long to perform call")]
    Timeout,
}

#[derive(Error, Debug)]
pub enum ContractCallError {
    #[error("ABI error: {0:#}")]
    ABIError(anyhow::Error),
    #[error("type mismatch, decoded value {0:?} is not of kind {1:?}")]
    TypeError(abi::DynSolValue, abi::DynSolType),
    #[error("error encoding input call data: {0:#}")]
    EncodingError(anyhow::Error),
    #[error("call error: {0}")]
    AlloyError(RpcError<TransportErrorKind>),
    #[error("ethereum node took too long to perform call")]
    Timeout,
    #[error("internal error: {0}")]
    Internal(String),
}

impl From<ContractCallError> for MappingError {
    fn from(e: ContractCallError) -> Self {
        match e {
            // Any error reported by the Ethereum node could be due to the block no longer being on
            // the main chain. This is very unespecific but we don't want to risk failing a
            // subgraph due to a transient error such as a reorg.
            ContractCallError::AlloyError(e) => MappingError::PossibleReorg(anyhow::anyhow!(
                "Ethereum node returned an error for an eth_call: {e}"
            )),
            // Also retry on timeouts.
            ContractCallError::Timeout => MappingError::PossibleReorg(anyhow::anyhow!(
                "Ethereum node did not respond in time to eth_call"
            )),
            e => MappingError::Unknown(anyhow::anyhow!("Error when making an eth_call: {e}")),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Ord, PartialOrd, Hash)]
enum LogFilterNode {
    Contract(Address),
    Event(EventSignature),
}

/// Corresponds to an `eth_getLogs` call.
#[derive(Clone, Debug)]
pub struct EthGetLogsFilter {
    pub contracts: Vec<Address>,
    pub event_signatures: Vec<B256>,
    pub topic1: Option<Vec<B256>>,
    pub topic2: Option<Vec<B256>>,
    pub topic3: Option<Vec<B256>>,
}

impl EthGetLogsFilter {
    /// Convert to alloy Filter for the given block range
    pub fn to_alloy_filter(&self, from: BlockNumber, to: BlockNumber) -> alloy::rpc::types::Filter {
        let mut filter_builder = alloy::rpc::types::Filter::new()
            .from_block(alloy::rpc::types::BlockNumberOrTag::Number(from as u64))
            .to_block(alloy::rpc::types::BlockNumberOrTag::Number(to as u64))
            .address(self.contracts.clone())
            .event_signature(self.event_signatures.clone());

        if let Some(ref topic1) = self.topic1 {
            filter_builder = filter_builder.topic1(topic1.clone());
        }
        if let Some(ref topic2) = self.topic2 {
            filter_builder = filter_builder.topic2(topic2.clone());
        }
        if let Some(ref topic3) = self.topic3 {
            filter_builder = filter_builder.topic3(topic3.clone());
        }

        filter_builder
    }

    fn from_contract(address: Address) -> Self {
        EthGetLogsFilter {
            contracts: vec![address],
            event_signatures: vec![],
            topic1: None,
            topic2: None,
            topic3: None,
        }
    }

    fn from_event(event: B256) -> Self {
        EthGetLogsFilter {
            contracts: vec![],
            event_signatures: vec![event],
            topic1: None,
            topic2: None,
            topic3: None,
        }
    }

    fn from_event_with_topics(event: EventSignatureWithTopics) -> Self {
        EthGetLogsFilter {
            contracts: event.address.map_or(vec![], |a| vec![a]),
            event_signatures: vec![event.signature],
            topic1: event.topic1,
            topic2: event.topic2,
            topic3: event.topic3,
        }
    }
}

impl fmt::Display for EthGetLogsFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let base_msg = if self.contracts.len() == 1 {
            format!(
                "contract {:?}, {} events",
                self.contracts[0],
                self.event_signatures.len()
            )
        } else if self.event_signatures.len() == 1 {
            format!(
                "event {:?}, {} contracts",
                self.event_signatures[0],
                self.contracts.len()
            )
        } else {
            "unspecified filter".to_string()
        };

        // Helper to format topics as strings
        let format_topics = |topics: &Option<Vec<B256>>| -> String {
            topics.as_ref().map_or_else(
                || "None".to_string(),
                |ts| {
                    let signatures: Vec<String> = ts.iter().map(|t| format!("{:?}", t)).collect();
                    signatures.join(", ")
                },
            )
        };

        // Constructing topic strings
        let topics_msg = format!(
            ", topic1: [{}], topic2: [{}], topic3: [{}]",
            format_topics(&self.topic1),
            format_topics(&self.topic2),
            format_topics(&self.topic3),
        );

        // Combine the base message with topic information
        write!(f, "{}{}", base_msg, topics_msg)
    }
}

#[derive(Clone, Debug, Default)]
pub struct TriggerFilter {
    pub(crate) log: EthereumLogFilter,
    pub(crate) call: EthereumCallFilter,
    pub(crate) block: EthereumBlockFilter,
}

impl TriggerFilter {
    pub(crate) fn requires_traces(&self) -> bool {
        !self.call.is_empty() || self.block.requires_traces()
    }

    #[cfg(debug_assertions)]
    pub fn log(&self) -> &EthereumLogFilter {
        &self.log
    }

    #[cfg(debug_assertions)]
    pub fn call(&self) -> &EthereumCallFilter {
        &self.call
    }

    #[cfg(debug_assertions)]
    pub fn block(&self) -> &EthereumBlockFilter {
        &self.block
    }
}

impl bc::TriggerFilter<Chain> for TriggerFilter {
    fn extend<'a>(&mut self, data_sources: impl Iterator<Item = &'a DataSource> + Clone) {
        self.log
            .extend(EthereumLogFilter::from_data_sources(data_sources.clone()));
        self.call
            .extend(EthereumCallFilter::from_data_sources(data_sources.clone()));
        self.block
            .extend(EthereumBlockFilter::from_data_sources(data_sources));
    }

    fn node_capabilities(&self) -> NodeCapabilities {
        NodeCapabilities {
            archive: false,
            traces: self.requires_traces(),
        }
    }

    fn extend_with_template(
        &mut self,
        data_sources: impl Iterator<Item = <Chain as bc::Blockchain>::DataSourceTemplate>,
    ) {
        for data_source in data_sources {
            self.log
                .extend(EthereumLogFilter::from_mapping(&data_source.mapping));

            self.call
                .extend(EthereumCallFilter::from_mapping(&data_source.mapping));

            self.block
                .extend(EthereumBlockFilter::from_mapping(&data_source.mapping));
        }
    }

    fn to_firehose_filter(self) -> Vec<prost_types::Any> {
        let EthereumBlockFilter {
            polling_intervals,
            contract_addresses: _contract_addresses,
            trigger_every_block,
        } = self.block.clone();

        // If polling_intervals is empty this will return true, else it will be true only if all intervals are 0
        // ie: All triggers are initialization handlers. We do not need firehose to send all block headers for
        // initialization handlers
        let has_initilization_triggers_only = polling_intervals.iter().all(|(_, i)| *i == 0);

        let log_filters: Vec<LogFilter> = self.log.into();
        let mut call_filters: Vec<CallToFilter> = self.call.into();
        call_filters.extend(Into::<Vec<CallToFilter>>::into(self.block));

        if call_filters.is_empty() && log_filters.is_empty() && !trigger_every_block {
            return Vec::new();
        }

        let combined_filter = CombinedFilter {
            log_filters,
            call_filters,
            // We need firehose to send all block headers when `trigger_every_block` is true and when
            // We have polling triggers which are not from initiallization handlers
            send_all_block_headers: trigger_every_block || !has_initilization_triggers_only,
        };

        vec![Any {
            type_url: COMBINED_FILTER_TYPE_URL.into(),
            value: combined_filter.encode_to_vec(),
        }]
    }
}

#[derive(Clone, Debug, Default)]
pub struct EthereumLogFilter {
    /// Log filters can be represented as a bipartite graph between contracts and events. An edge
    /// exists between a contract and an event if a data source for the contract has a trigger for
    /// the event.
    /// Edge weights are booleans indicating whether the trigger requires a transaction receipt.
    contracts_and_events_graph: MergeGraph,

    /// Event sigs with no associated address, matching on all addresses.
    /// Values are booleans indicating whether the trigger requires a transaction receipt.
    wildcard_events: MergeMap<EventSignature>,
    /// Events with any of the topic filters set.
    /// Values are booleans indicating whether the trigger requires a transaction receipt.
    events_with_topic_filters: MergeMap<EventSignatureWithTopics>,
}

/// `HashMap<K, bool>` wrapper whose values are OR-merged on every write.
///
/// The only mutator that writes values is [`MergeMap::or_insert`] — the inner
/// `HashMap` is private so callers cannot bypass the merge via
/// `HashMap::insert`. Used by `EthereumLogFilter` to track per-key receipt
/// requirements where any handler asking for a receipt at a given key forces
/// receipt fetching.
#[derive(Clone, Debug)]
struct MergeMap<K: Eq + Hash>(HashMap<K, bool>);

impl<K: Eq + Hash> Default for MergeMap<K> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<K: Eq + Hash> MergeMap<K> {
    fn or_insert(&mut self, k: K, v: bool) {
        self.0.entry(k).and_modify(|e| *e |= v).or_insert(v);
    }

    fn get(&self, k: &K) -> Option<&bool> {
        self.0.get(k)
    }

    fn contains_key(&self, k: &K) -> bool {
        self.0.contains_key(k)
    }

    fn iter(&self) -> impl Iterator<Item = (&K, &bool)> + '_ {
        self.0.iter()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<K: Eq + Hash> IntoIterator for MergeMap<K> {
    type Item = (K, bool);
    type IntoIter = std::collections::hash_map::IntoIter<K, bool>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// `GraphMap<LogFilterNode, bool, _>` wrapper that OR-merges edge weights on
/// every write.
///
/// The only mutator that writes edge weights is [`MergeGraph::or_add_edge`] —
/// the inner `GraphMap` is private so callers cannot bypass the merge via
/// `GraphMap::add_edge`.
#[derive(Clone, Debug)]
struct MergeGraph(GraphMap<LogFilterNode, bool, petgraph::Undirected>);

impl Default for MergeGraph {
    fn default() -> Self {
        Self(GraphMap::new())
    }
}

impl MergeGraph {
    fn or_add_edge(&mut self, a: LogFilterNode, b: LogFilterNode, v: bool) {
        // Short-circuit on `v == true`: a `true` weight always wins over any
        // prior weight, so we can skip the edge_weight lookup entirely.
        let merged = v || self.0.edge_weight(a, b).copied().unwrap_or(false);
        self.0.add_edge(a, b, merged);
    }

    fn edge_weight(&self, a: LogFilterNode, b: LogFilterNode) -> Option<&bool> {
        self.0.edge_weight(a, b)
    }

    fn contains_edge(&self, a: LogFilterNode, b: LogFilterNode) -> bool {
        self.0.contains_edge(a, b)
    }

    fn edge_count(&self) -> usize {
        self.0.edge_count()
    }

    fn nodes(&self) -> impl Iterator<Item = LogFilterNode> + '_ {
        self.0.nodes()
    }

    fn neighbors(&self, n: LogFilterNode) -> impl Iterator<Item = LogFilterNode> + '_ {
        self.0.neighbors(n)
    }

    fn remove_node(&mut self, n: LogFilterNode) -> bool {
        self.0.remove_node(n)
    }

    fn all_edges(&self) -> impl Iterator<Item = (LogFilterNode, LogFilterNode, &bool)> {
        self.0.all_edges()
    }
}

impl From<EthereumLogFilter> for Vec<LogFilter> {
    fn from(val: EthereumLogFilter) -> Self {
        val.eth_get_logs_filters(ENV_VARS.get_logs_max_contracts)
            .map(
                |EthGetLogsFilter {
                     contracts,
                     event_signatures,
                     .. // TODO: Handle events with topic filters for firehose
                 }| LogFilter {
                    addresses: contracts
                        .iter()
                        .map(|addr| addr.to_vec())
                        .collect_vec(),
                    event_signatures: event_signatures
                        .iter()
                        .map(|sig| sig.to_vec())
                        .collect_vec(),
                },
            )
            .collect_vec()
    }
}

impl EthereumLogFilter {
    /// Check if this filter matches the specified `Log`.
    pub fn matches(&self, log: &Log) -> bool {
        // First topic should be event sig
        match log.topics().first() {
            None => false,

            Some(sig) => {
                // The `Log` matches the filter either if the filter contains
                // a (contract address, event signature) pair that matches the
                // `Log`, or if the filter contains wildcard event that matches.
                let contract = LogFilterNode::Contract(log.address());
                let event = LogFilterNode::Event(*sig);
                self.contracts_and_events_graph
                    .contains_edge(contract, event)
                    || self.wildcard_events.contains_key(sig)
                    || self
                        .events_with_topic_filters
                        .iter()
                        .any(|(e, _)| e.matches(Some(&log.address()), *sig, log.topics()))
            }
        }
    }

    /// Similar to [`matches`], checks if a transaction receipt is required for this log filter.
    pub fn requires_transaction_receipt(
        &self,
        event_signature: &B256,
        contract_address: Option<&Address>,
        topics: &[B256],
    ) -> bool {
        // Check for wildcard events first.
        if self.wildcard_events.get(event_signature) == Some(&true) {
            return true;
        }

        // Next, check events with topic filters.
        if self
            .events_with_topic_filters
            .iter()
            .any(|(event_with_topics, &requires_receipt)| {
                requires_receipt
                    && event_with_topics.matches(contract_address, *event_signature, topics)
            })
        {
            return true;
        }

        // Finally, check the contracts_and_events_graph if a contract address is specified.
        if let Some(address) = contract_address {
            let contract_node = LogFilterNode::Contract(*address);
            let event_node = LogFilterNode::Event(*event_signature);

            if self
                .contracts_and_events_graph
                .edge_weight(contract_node, event_node)
                == Some(&true)
            {
                return true;
            }
        }

        // If none of the conditions above match, return false.
        false
    }

    pub fn from_data_sources<'a>(iter: impl IntoIterator<Item = &'a DataSource>) -> Self {
        let mut this = EthereumLogFilter::default();
        for ds in iter {
            for event_handler in ds.mapping.event_handlers.iter() {
                let event_sig = event_handler.topic0();
                match ds.address {
                    Some(contract) if !event_handler.has_additional_topics() => {
                        this.contracts_and_events_graph.or_add_edge(
                            LogFilterNode::Contract(contract),
                            LogFilterNode::Event(event_sig),
                            event_handler.receipt,
                        );
                    }
                    Some(contract) => {
                        this.events_with_topic_filters.or_insert(
                            EventSignatureWithTopics::new(
                                Some(contract),
                                event_sig,
                                event_handler.topic1.clone(),
                                event_handler.topic2.clone(),
                                event_handler.topic3.clone(),
                            ),
                            event_handler.receipt,
                        );
                    }

                    None if (!event_handler.has_additional_topics()) => {
                        this.wildcard_events
                            .or_insert(event_sig, event_handler.receipt);
                    }

                    None => {
                        this.events_with_topic_filters.or_insert(
                            EventSignatureWithTopics::new(
                                ds.address,
                                event_sig,
                                event_handler.topic1.clone(),
                                event_handler.topic2.clone(),
                                event_handler.topic3.clone(),
                            ),
                            event_handler.receipt,
                        );
                    }
                }
            }
        }
        this
    }

    pub fn from_mapping(mapping: &Mapping) -> Self {
        let mut this = EthereumLogFilter::default();
        for event_handler in &mapping.event_handlers {
            let signature = event_handler.topic0();
            this.wildcard_events
                .or_insert(signature, event_handler.receipt);
        }
        this
    }

    /// Extends this log filter with another one.
    ///
    /// The `receipt` flag stored at each filter key is OR-combined across the
    /// two filters: a key whose receipt requirement is `true` in either filter
    /// stays `true` in the merged result. Overwriting with the incoming value
    /// would drop a prior `true` and silently downgrade receipt fetching for
    /// any handler that declared `receipt: true` at that key.
    pub fn extend(&mut self, other: EthereumLogFilter) {
        if other.is_empty() {
            return;
        };

        // Destructure to make sure we're checking all fields.
        let EthereumLogFilter {
            contracts_and_events_graph,
            wildcard_events,
            events_with_topic_filters,
        } = other;
        for (s, t, e) in contracts_and_events_graph.all_edges() {
            self.contracts_and_events_graph.or_add_edge(s, t, *e);
        }
        for (k, v) in wildcard_events {
            self.wildcard_events.or_insert(k, v);
        }
        for (k, v) in events_with_topic_filters {
            self.events_with_topic_filters.or_insert(k, v);
        }
    }

    /// An empty filter is one that never matches.
    pub fn is_empty(&self) -> bool {
        // Destructure to make sure we're checking all fields.
        let EthereumLogFilter {
            contracts_and_events_graph,
            wildcard_events,
            events_with_topic_filters,
        } = self;
        contracts_and_events_graph.edge_count() == 0
            && wildcard_events.is_empty()
            && events_with_topic_filters.is_empty()
    }

    /// Filters for `eth_getLogs` calls. The filters will not return false positives. This attempts
    /// to balance between having granular filters but too many calls and having few calls but too
    /// broad filters causing the Ethereum endpoint to timeout.
    pub fn eth_get_logs_filters(
        self,
        get_logs_max_contracts: usize,
    ) -> impl Iterator<Item = EthGetLogsFilter> {
        let mut filters = Vec::new();

        // Start with the wildcard event filters.
        filters.extend(
            self.wildcard_events
                .into_iter()
                .map(|(k, _)| EthGetLogsFilter::from_event(k)),
        );

        // Handle events with topic filters.
        filters.extend(
            self.events_with_topic_filters
                .into_iter()
                .map(|(k, _)| EthGetLogsFilter::from_event_with_topics(k)),
        );

        // The current algorithm is to repeatedly find the maximum cardinality vertex and turn all
        // of its edges into a filter. This is nice because it is neutral between filtering by
        // contract or by events, if there are many events that appear on only one data source
        // we'll filter by many events on a single contract, but if there is an event that appears
        // on a lot of data sources we'll filter by many contracts with a single event.
        //
        // From a theoretical standpoint we're finding a vertex cover, and this is not the optimal
        // algorithm to find a minimum vertex cover, but should be fine as an approximation.
        //
        // One optimization we're not doing is to merge nodes that have the same neighbors into a
        // single node. For example if a subgraph has two data sources, each with the same two
        // events, we could cover that with a single filter and no false positives. However that
        // might cause the filter to become too broad, so at the moment it seems excessive.
        let mut g = self.contracts_and_events_graph;
        while g.edge_count() > 0 {
            let mut push_filter = |filter: EthGetLogsFilter| {
                // Sanity checks:
                // - The filter is not a wildcard because all nodes have neighbors.
                // - The graph is bipartite.
                assert!(!filter.contracts.is_empty() && !filter.event_signatures.is_empty());
                assert!(filter.contracts.len() == 1 || filter.event_signatures.len() == 1);
                filters.push(filter);
            };

            // If there are edges, there are vertexes.
            let max_vertex = g.nodes().max_by_key(|&n| g.neighbors(n).count()).unwrap();
            let mut filter = match max_vertex {
                LogFilterNode::Contract(address) => EthGetLogsFilter::from_contract(address),
                LogFilterNode::Event(event_sig) => EthGetLogsFilter::from_event(event_sig),
            };
            for neighbor in g.neighbors(max_vertex) {
                match neighbor {
                    LogFilterNode::Contract(address) => {
                        if filter.contracts.len() == get_logs_max_contracts {
                            // The batch size was reached, register the filter and start a new one.
                            let event = filter.event_signatures[0];
                            push_filter(filter);
                            filter = EthGetLogsFilter::from_event(event);
                        }
                        filter.contracts.push(address);
                    }
                    LogFilterNode::Event(event_sig) => filter.event_signatures.push(event_sig),
                }
            }

            push_filter(filter);
            g.remove_node(max_vertex);
        }
        filters.into_iter()
    }

    #[cfg(debug_assertions)]
    pub fn contract_addresses(&self) -> impl Iterator<Item = Address> + '_ {
        self.contracts_and_events_graph
            .nodes()
            .filter_map(|node| match node {
                LogFilterNode::Contract(address) => Some(address),
                LogFilterNode::Event(_) => None,
            })
    }
}

#[derive(Clone, Debug, Default)]
pub struct EthereumCallFilter {
    // Each call filter has a map of filters keyed by address, each containing a tuple with
    // start_block and the set of function signatures
    pub contract_addresses_function_signatures:
        HashMap<Address, (BlockNumber, HashSet<FunctionSelector>)>,

    pub wildcard_signatures: HashSet<FunctionSelector>,
}

impl From<EthereumCallFilter> for Vec<CallToFilter> {
    fn from(val: EthereumCallFilter) -> Self {
        if val.is_empty() {
            return Vec::new();
        }

        let EthereumCallFilter {
            contract_addresses_function_signatures,
            wildcard_signatures,
        } = val;

        let mut filters: Vec<CallToFilter> = contract_addresses_function_signatures
            .into_iter()
            .map(|(addr, (_, sigs))| CallToFilter {
                addresses: vec![addr.to_vec()],
                signatures: sigs.into_iter().map(|x| x.to_vec()).collect_vec(),
            })
            .collect();

        if !wildcard_signatures.is_empty() {
            filters.push(CallToFilter {
                addresses: vec![],
                signatures: wildcard_signatures
                    .into_iter()
                    .map(|x| x.to_vec())
                    .collect_vec(),
            });
        }

        filters
    }
}

impl EthereumCallFilter {
    pub fn matches(&self, call: &EthereumCall) -> bool {
        // Calls returned by Firehose actually contains pure transfers and smart
        // contract calls. If the input is less than 4 bytes, we assume it's a pure transfer
        // and discards those.
        if call.input.0.len() < 4 {
            return false;
        }

        // The `call.input.len()` is validated in the
        // DataSource::match_and_decode function.
        // Those calls are logged as warning and skipped.
        //
        // See 280b0108-a96e-4738-bb37-60ce11eeb5bf
        let call_signature = &call.input.0[..4];

        // Ensure the call is to a contract the filter expressed an interest in
        match self.contract_addresses_function_signatures.get(&call.to) {
            // If the call is to a contract with no specified functions, keep the call
            //
            // Allows the ability to genericly match on all calls to a contract.
            // Caveat is this catch all clause limits you from matching with a specific call
            // on the same address
            Some(v) if v.1.is_empty() => true,
            // There are some relevant signatures to test
            // this avoids having to call extend for every match call, checks the contract specific funtions, then falls
            // back on wildcards
            Some(v) => {
                let sig = &v.1;
                sig.contains(call_signature) || self.wildcard_signatures.contains(call_signature)
            }
            // no contract specific functions, check wildcards
            None => self.wildcard_signatures.contains(call_signature),
        }
    }

    pub fn from_mapping(mapping: &Mapping) -> Self {
        let functions = mapping
            .call_handlers
            .iter()
            .map(move |call_handler| {
                let sig = keccak256(call_handler.function.as_bytes());
                [sig[0], sig[1], sig[2], sig[3]]
            })
            .collect();

        Self {
            wildcard_signatures: functions,
            contract_addresses_function_signatures: HashMap::new(),
        }
    }

    pub fn from_data_sources<'a>(iter: impl IntoIterator<Item = &'a DataSource>) -> Self {
        iter.into_iter()
            .filter_map(|data_source| data_source.address.map(|addr| (addr, data_source)))
            .flat_map(|(contract_addr, data_source)| {
                let start_block = data_source.start_block;
                data_source
                    .mapping
                    .call_handlers
                    .iter()
                    .map(move |call_handler| {
                        let sig = keccak256(call_handler.function.as_bytes());
                        (start_block, contract_addr, [sig[0], sig[1], sig[2], sig[3]])
                    })
            })
            .collect()
    }

    /// Extends this call filter with another one.
    pub fn extend(&mut self, other: EthereumCallFilter) {
        if other.is_empty() {
            return;
        };

        let EthereumCallFilter {
            contract_addresses_function_signatures,
            wildcard_signatures,
        } = other;

        // Extend existing address / function signature key pairs
        // Add new address / function signature key pairs from the provided EthereumCallFilter
        for (address, (proposed_start_block, new_sigs)) in
            contract_addresses_function_signatures.into_iter()
        {
            match self
                .contract_addresses_function_signatures
                .get_mut(&address)
            {
                Some((existing_start_block, existing_sigs)) => {
                    *existing_start_block = cmp::min(proposed_start_block, *existing_start_block);
                    existing_sigs.extend(new_sigs);
                }
                None => {
                    self.contract_addresses_function_signatures
                        .insert(address, (proposed_start_block, new_sigs));
                }
            }
        }

        self.wildcard_signatures.extend(wildcard_signatures);
    }

    /// An empty filter is one that never matches.
    pub fn is_empty(&self) -> bool {
        // Destructure to make sure we're checking all fields.
        let EthereumCallFilter {
            contract_addresses_function_signatures,
            wildcard_signatures: wildcard_matches,
        } = self;
        contract_addresses_function_signatures.is_empty() && wildcard_matches.is_empty()
    }
}

impl FromIterator<(BlockNumber, Address, FunctionSelector)> for EthereumCallFilter {
    fn from_iter<I>(iter: I) -> Self
    where
        I: IntoIterator<Item = (BlockNumber, Address, FunctionSelector)>,
    {
        let mut lookup: HashMap<Address, (BlockNumber, HashSet<FunctionSelector>)> = HashMap::new();
        iter.into_iter()
            .for_each(|(start_block, address, function_signature)| {
                let entry = lookup
                    .entry(address)
                    .or_insert((start_block, HashSet::default()));
                if entry.0 > start_block {
                    entry.0 = start_block;
                }
                entry.1.insert(function_signature);
            });
        EthereumCallFilter {
            contract_addresses_function_signatures: lookup,
            wildcard_signatures: HashSet::new(),
        }
    }
}

impl From<&EthereumBlockFilter> for EthereumCallFilter {
    fn from(ethereum_block_filter: &EthereumBlockFilter) -> Self {
        Self {
            contract_addresses_function_signatures: ethereum_block_filter
                .contract_addresses
                .iter()
                .map(|(start_block_opt, address)| {
                    (*address, (*start_block_opt, HashSet::default()))
                })
                .collect::<HashMap<Address, (BlockNumber, HashSet<FunctionSelector>)>>(),
            wildcard_signatures: HashSet::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct EthereumBlockFilter {
    /// Used for polling block handlers, a hashset of (start_block, polling_interval)
    pub polling_intervals: HashSet<(BlockNumber, i32)>,
    pub contract_addresses: HashSet<(BlockNumber, Address)>,
    pub trigger_every_block: bool,
}

impl From<EthereumBlockFilter> for Vec<CallToFilter> {
    fn from(val: EthereumBlockFilter) -> Self {
        val.contract_addresses
            .into_iter()
            .map(|(_, addr)| addr)
            .sorted()
            .dedup_by(|x, y| x == y)
            .map(|addr| CallToFilter {
                addresses: vec![addr.to_vec()],
                signatures: vec![],
            })
            .collect_vec()
    }
}

impl EthereumBlockFilter {
    /// from_mapping ignores contract addresses in this use case because templates can't provide Address or BlockNumber
    /// ahead of time. This means the filters applied to the block_stream need to be broad, in this case,
    /// specifically, will match all blocks. The blocks are then further filtered by the subgraph instance manager
    /// which keeps track of deployed contracts and relevant addresses.
    pub fn from_mapping(mapping: &Mapping) -> Self {
        Self {
            polling_intervals: HashSet::new(),
            contract_addresses: HashSet::new(),
            trigger_every_block: !mapping.block_handlers.is_empty(),
        }
    }

    pub fn from_data_sources<'a>(iter: impl IntoIterator<Item = &'a DataSource>) -> Self {
        iter.into_iter()
            .filter(|data_source| data_source.address.is_some())
            .fold(Self::default(), |mut filter_opt, data_source| {
                let has_block_handler_with_call_filter = data_source
                    .mapping
                    .block_handlers
                    .clone()
                    .into_iter()
                    .any(|block_handler| {
                        matches!(block_handler.filter, Some(BlockHandlerFilter::Call))
                    });

                let has_block_handler_without_filter = data_source
                    .mapping
                    .block_handlers
                    .clone()
                    .into_iter()
                    .any(|block_handler| block_handler.filter.is_none());

                filter_opt.extend(Self {
                    trigger_every_block: has_block_handler_without_filter,
                    polling_intervals: data_source
                        .mapping
                        .block_handlers
                        .clone()
                        .into_iter()
                        .filter_map(|block_handler| match block_handler.filter {
                            Some(BlockHandlerFilter::Polling { every }) => {
                                Some((data_source.start_block, every.get() as i32))
                            }
                            Some(BlockHandlerFilter::Once) => Some((data_source.start_block, 0)),
                            _ => None,
                        })
                        .collect(),
                    contract_addresses: if has_block_handler_with_call_filter {
                        vec![(data_source.start_block, data_source.address.unwrap())]
                            .into_iter()
                            .collect()
                    } else {
                        HashSet::default()
                    },
                });
                filter_opt
            })
    }

    pub fn extend(&mut self, other: EthereumBlockFilter) {
        if other.is_empty() {
            return;
        };

        let EthereumBlockFilter {
            polling_intervals,
            contract_addresses,
            trigger_every_block,
        } = other;

        self.trigger_every_block = self.trigger_every_block || trigger_every_block;

        for other in contract_addresses {
            let (other_start_block, other_address) = other;

            match self.find_contract_address(&other.1) {
                Some((current_start_block, current_address)) => {
                    if other_start_block < current_start_block {
                        self.contract_addresses
                            .remove(&(current_start_block, current_address));
                        self.contract_addresses
                            .insert((other_start_block, other_address));
                    }
                }
                None => {
                    self.contract_addresses
                        .insert((other_start_block, other_address));
                }
            }
        }

        for (other_start_block, other_polling_interval) in &polling_intervals {
            self.polling_intervals
                .insert((*other_start_block, *other_polling_interval));
        }
    }

    fn requires_traces(&self) -> bool {
        !self.contract_addresses.is_empty()
    }

    /// An empty filter is one that never matches.
    pub fn is_empty(&self) -> bool {
        let Self {
            contract_addresses,
            polling_intervals,
            trigger_every_block,
        } = self;
        // If we are triggering every block, we are of course not empty
        !*trigger_every_block && contract_addresses.is_empty() && polling_intervals.is_empty()
    }

    fn find_contract_address(&self, candidate: &Address) -> Option<(i32, Address)> {
        self.contract_addresses
            .iter()
            .find(|(_, current_address)| candidate == current_address)
            .cloned()
    }
}

pub enum ProviderStatus {
    Working,
    VersionFail,
    GenesisFail,
    VersionTimeout,
    GenesisTimeout,
}

impl From<ProviderStatus> for f64 {
    fn from(state: ProviderStatus) -> Self {
        match state {
            ProviderStatus::Working => 0.0,
            ProviderStatus::VersionFail => 1.0,
            ProviderStatus::GenesisFail => 2.0,
            ProviderStatus::VersionTimeout => 3.0,
            ProviderStatus::GenesisTimeout => 4.0,
        }
    }
}

const STATUS_HELP: &str = "0 = ok, 1 = net_version failed, 2 = get genesis failed, 3 = net_version timeout, 4 = get genesis timeout";
#[derive(Debug, Clone)]
pub struct ProviderEthRpcMetrics {
    request_duration: Box<HistogramVec>,
    errors: Box<CounterVec>,
    status: Box<GaugeVec>,
}

impl ProviderEthRpcMetrics {
    pub fn new(registry: Arc<MetricsRegistry>) -> Self {
        let request_duration = registry
            .new_histogram_vec(
                "eth_rpc_request_duration",
                "Measures eth rpc request duration",
                vec![String::from("method"), String::from("provider")],
                vec![0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4, 12.8, 25.6],
            )
            .unwrap();
        let errors = registry
            .new_counter_vec(
                "eth_rpc_errors",
                "Counts eth rpc request errors",
                vec![String::from("method"), String::from("provider")],
            )
            .unwrap();
        let status_help = format!("Whether the provider has failed ({STATUS_HELP})");
        let status = registry
            .new_gauge_vec(
                "eth_rpc_status",
                &status_help,
                vec![String::from("provider")],
            )
            .unwrap();
        Self {
            request_duration,
            errors,
            status,
        }
    }

    pub fn observe_request(&self, duration: f64, method: &str, provider: &str) {
        self.request_duration
            .with_label_values(&[method, provider])
            .observe(duration);
    }

    pub fn add_error(&self, method: &str, provider: &str) {
        self.errors.with_label_values(&[method, provider]).inc();
    }

    pub fn set_status(&self, status: ProviderStatus, provider: &str) {
        self.status
            .with_label_values(&[provider])
            .set(status.into());
    }
}

#[derive(Clone)]
pub struct SubgraphEthRpcMetrics {
    request_duration: GaugeVec,
    errors: CounterVec,
    deployment: String,
}

impl SubgraphEthRpcMetrics {
    pub fn new(registry: Arc<MetricsRegistry>, subgraph_hash: &str) -> Self {
        let request_duration = registry
            .global_gauge_vec(
                "deployment_eth_rpc_request_duration",
                "Measures eth rpc request duration for a subgraph deployment",
                vec!["deployment", "method", "provider"].as_slice(),
            )
            .unwrap();
        let errors = registry
            .global_counter_vec(
                "deployment_eth_rpc_errors",
                "Counts eth rpc request errors for a subgraph deployment",
                vec!["deployment", "method", "provider"].as_slice(),
            )
            .unwrap();
        Self {
            request_duration,
            errors,
            deployment: subgraph_hash.into(),
        }
    }

    pub fn observe_request(&self, duration: f64, method: &str, provider: &str) {
        self.request_duration
            .with_label_values(&[self.deployment.as_str(), method, provider])
            .set(duration);
    }

    pub fn add_error(&self, method: &str, provider: &str) {
        self.errors
            .with_label_values(&[self.deployment.as_str(), method, provider])
            .inc();
    }
}

/// Common trait for components that watch and manage access to Ethereum.
///
/// Implementations may be implemented against an in-process Ethereum node
/// or a remote node over RPC.
#[async_trait]
pub trait EthereumAdapter: Send + Sync + 'static {
    /// The `provider.label` from the adapter's configuration
    fn provider(&self) -> &str;

    /// Ask the Ethereum node for some identifying information about the Ethereum network it is
    /// connected to.
    async fn net_identifiers(&self) -> Result<ChainIdentifier, Error>;

    /// Get the latest block, with only the header and transaction hashes.
    async fn latest_block_ptr(&self, logger: &Logger) -> Result<BlockPtr, bc::IngestorError>;

    /// Load Ethereum blocks in bulk, returning results as they come back as a Stream.
    /// May use the `chain_store` as a cache.
    async fn load_blocks(
        &self,
        logger: Logger,
        chain_store: Arc<dyn ChainStore>,
        block_hashes: HashSet<B256>,
    ) -> Result<Vec<Arc<LightEthereumBlock>>, Error>;

    /// Find a block by its hash.
    async fn block_by_hash(
        &self,
        logger: &Logger,
        block_hash: B256,
    ) -> Result<Option<AnyBlock>, Error>;

    async fn block_by_number(
        &self,
        logger: &Logger,
        block_number: BlockNumber,
    ) -> Result<Option<AnyBlock>, Error>;

    /// Load full information for the specified `block` (in particular, transaction receipts).
    async fn load_full_block(
        &self,
        logger: &Logger,
        block: AnyBlock,
    ) -> Result<EthereumBlock, bc::IngestorError>;

    /// Finds the hash and number of the lowest non-null block with height greater than or equal to
    /// the given number.
    ///
    /// Note that the same caveats on reorgs apply as for `block_hash_by_block_number`, and must
    /// also be considered for the resolved block, in case it is higher than the requested number.
    async fn next_existing_ptr_to_number(
        &self,
        logger: &Logger,
        block_number: BlockNumber,
    ) -> Result<BlockPtr, Error>;

    /// Call the function of a smart contract. A return of `None` indicates
    /// that the call reverted. The returned `CallSource` indicates where
    /// the result came from for accounting purposes
    async fn contract_call(
        &self,
        logger: &Logger,
        call: &ContractCall,
        cache: Arc<dyn EthereumCallCache>,
    ) -> Result<(Option<Vec<abi::DynSolValue>>, call::Source), ContractCallError>;

    /// Make multiple contract calls in a single batch. The returned `Vec`
    /// has results in the same order as the calls in `calls` on input. The
    /// calls must all be for the same block
    async fn contract_calls(
        &self,
        logger: &Logger,
        calls: &[&ContractCall],
        cache: Arc<dyn EthereumCallCache>,
    ) -> Result<Vec<(Option<Vec<abi::DynSolValue>>, call::Source)>, ContractCallError>;

    async fn get_balance(
        &self,
        logger: &Logger,
        address: Address,
        block_ptr: BlockPtr,
    ) -> Result<alloy::primitives::U256, EthereumRpcError>;

    // Returns the compiled bytecode of a smart contract
    async fn get_code(
        &self,
        logger: &Logger,
        address: Address,
        block_ptr: BlockPtr,
    ) -> Result<alloy::primitives::Bytes, EthereumRpcError>;

    /// Returns a boolean indicating whether the adapter can reach
    /// the RPC provider it is configured to use.
    /// This is used to determine if a provider should be considered healthy.
    async fn is_reachable(&self) -> bool;
}

#[cfg(test)]
mod tests {
    use crate::adapter::{COMBINED_FILTER_TYPE_URL, FunctionSelector};

    use super::{EthereumBlockFilter, LogFilterNode};
    use super::{EthereumCallFilter, EthereumLogFilter, TriggerFilter};

    use base64::prelude::*;
    use graph::blockchain::TriggerFilter as _;
    use graph::firehose::{CallToFilter, CombinedFilter, LogFilter, MultiLogFilter};
    use graph::prelude::EthereumCall;
    use graph::prelude::alloy::primitives::{Address, B256, Bytes, U256};
    use hex::ToHex;
    use itertools::Itertools;
    use prost::Message;
    use prost_types::Any;

    use std::collections::{HashMap, HashSet};
    use std::iter::FromIterator;
    use std::str::FromStr;

    #[test]
    fn ethereum_log_filter_codec() {
        let hex_addr = "0x4c7b8591c50f4ad308d07d6294f2945e074420f5";
        let address = Address::from_str(hex_addr).expect("unable to parse addr");
        assert_eq!(hex_addr, format!("0x{}", address.encode_hex::<String>()));

        let event_sigs = vec![
            "0xafb42f194014ece77df0f9e4bc3ced9757555dc1fe7dc803161a2de3b7c4839a",
            "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
        ];

        let hex_sigs = event_sigs
            .iter()
            .map(|addr| {
                format!(
                    "0x{}",
                    B256::from_str(addr)
                        .expect("unable to parse addr")
                        .encode_hex::<String>()
                )
            })
            .collect_vec();

        assert_eq!(event_sigs, hex_sigs);

        let sigs = event_sigs
            .iter()
            .map(|addr| B256::from_str(addr).expect("unable to parse addr").to_vec())
            .collect_vec();

        let filter = LogFilter {
            addresses: vec![address.to_vec()],
            event_signatures: sigs,
        };
        // This base64 was provided by Streamingfast as a binding example of the expected encoded for the
        // addresses and signatures above.
        let expected_base64 = "CloKFEx7hZHFD0rTCNB9YpTylF4HRCD1EiCvtC8ZQBTs533w+eS8PO2XV1Vdwf59yAMWGi3jt8SDmhIg3fJSrRviyJtpwrBo/DeNqpUrp/FjxKEWKPVaTfUjs+8=";

        let filter = MultiLogFilter {
            log_filters: vec![filter],
        };

        let output = BASE64_STANDARD.encode(filter.encode_to_vec());
        assert_eq!(expected_base64, output);
    }

    #[test]
    fn ethereum_call_filter_codec() {
        let hex_addr = "0xeed2b7756e295a9300e53dd049aeb0751899bae3";
        let sig = "a9059cbb";
        let mut fs: FunctionSelector = [0u8; 4];
        let hex_sig = hex::decode(sig).expect("failed to parse sig");
        fs.copy_from_slice(&hex_sig[..]);

        let actual_sig = hex::encode(fs);
        assert_eq!(sig, actual_sig);

        let filter = LogFilter {
            addresses: vec![
                Address::from_str(hex_addr)
                    .expect("failed to parse address")
                    .to_vec(),
            ],
            event_signatures: vec![fs.to_vec()],
        };

        // This base64 was provided by Streamingfast as a binding example of the expected encoded for the
        // addresses and signatures above.
        let expected_base64 = "ChTu0rd1bilakwDlPdBJrrB1GJm64xIEqQWcuw==";

        let output = BASE64_STANDARD.encode(filter.encode_to_vec());
        assert_eq!(expected_base64, output);
    }

    #[test]
    fn ethereum_trigger_filter_to_firehose() {
        let sig = |value: u64| B256::from(U256::from(value));
        let mut filter = TriggerFilter {
            log: EthereumLogFilter::default(),
            call: EthereumCallFilter {
                contract_addresses_function_signatures: HashMap::from_iter(vec![
                    (address(0), (0, HashSet::from_iter(vec![[0u8; 4]]))),
                    (address(1), (1, HashSet::from_iter(vec![[1u8; 4]]))),
                    (address(2), (2, HashSet::new())),
                ]),
                wildcard_signatures: HashSet::new(),
            },
            block: EthereumBlockFilter {
                polling_intervals: HashSet::from_iter(vec![(1, 10), (3, 24)]),
                contract_addresses: HashSet::from_iter([
                    (100, address(1000)),
                    (200, address(2000)),
                    (300, address(3000)),
                    (400, address(1000)),
                    (500, address(1000)),
                ]),
                trigger_every_block: false,
            },
        };

        let expected_call_filters = vec![
            CallToFilter {
                addresses: vec![address(0).to_vec()],
                signatures: vec![[0u8; 4].to_vec()],
            },
            CallToFilter {
                addresses: vec![address(1).to_vec()],
                signatures: vec![[1u8; 4].to_vec()],
            },
            CallToFilter {
                addresses: vec![address(2).to_vec()],
                signatures: vec![],
            },
            CallToFilter {
                addresses: vec![address(1000).to_vec()],
                signatures: vec![],
            },
            CallToFilter {
                addresses: vec![address(2000).to_vec()],
                signatures: vec![],
            },
            CallToFilter {
                addresses: vec![address(3000).to_vec()],
                signatures: vec![],
            },
        ];

        filter.log.contracts_and_events_graph.or_add_edge(
            LogFilterNode::Contract(address(10)),
            LogFilterNode::Event(sig(100)),
            false,
        );
        filter.log.contracts_and_events_graph.or_add_edge(
            LogFilterNode::Contract(address(10)),
            LogFilterNode::Event(sig(101)),
            false,
        );
        filter.log.contracts_and_events_graph.or_add_edge(
            LogFilterNode::Contract(address(20)),
            LogFilterNode::Event(sig(100)),
            false,
        );

        let expected_log_filters = vec![
            LogFilter {
                addresses: vec![address(10).to_vec()],
                event_signatures: vec![sig(101).to_vec()],
            },
            LogFilter {
                addresses: vec![address(10).to_vec(), address(20).to_vec()],
                event_signatures: vec![sig(100).to_vec()],
            },
        ];

        let firehose_filter = filter.clone().to_firehose_filter();
        assert_eq!(1, firehose_filter.len());

        let firehose_filter: HashMap<_, _> = HashMap::from_iter::<Vec<(String, Any)>>(
            firehose_filter
                .into_iter()
                .map(|any| (any.type_url.clone(), any))
                .collect_vec(),
        );

        let mut combined_filter = &firehose_filter
            .get(COMBINED_FILTER_TYPE_URL)
            .expect("a CombinedFilter")
            .value[..];

        let combined_filter =
            CombinedFilter::decode(&mut combined_filter).expect("combined filter to decode");

        let CombinedFilter {
            log_filters: mut actual_log_filters,
            call_filters: mut actual_call_filters,
            send_all_block_headers: actual_send_all_block_headers,
        } = combined_filter;

        actual_call_filters.sort_by(|a, b| a.addresses.cmp(&b.addresses));
        for filter in actual_call_filters.iter_mut() {
            filter.signatures.sort();
        }
        assert_eq!(expected_call_filters, actual_call_filters);

        actual_log_filters.sort_by(|a, b| a.addresses.cmp(&b.addresses));
        for filter in actual_log_filters.iter_mut() {
            filter.event_signatures.sort();
        }
        assert_eq!(expected_log_filters, actual_log_filters);
        assert!(actual_send_all_block_headers);
    }

    #[test]
    fn ethereum_trigger_filter_to_firehose_every_block_plus_logfilter() {
        let address = |value: u64| Address::left_padding_from(&value.to_le_bytes());
        let sig = |value: u64| B256::left_padding_from(&value.to_le_bytes());
        let mut filter = TriggerFilter {
            log: EthereumLogFilter::default(),
            call: EthereumCallFilter {
                contract_addresses_function_signatures: HashMap::new(),
                wildcard_signatures: HashSet::new(),
            },
            block: EthereumBlockFilter {
                polling_intervals: HashSet::default(),
                contract_addresses: HashSet::new(),
                trigger_every_block: true,
            },
        };

        filter.log.contracts_and_events_graph.or_add_edge(
            LogFilterNode::Contract(address(10)),
            LogFilterNode::Event(sig(101)),
            false,
        );

        let expected_log_filters = vec![LogFilter {
            addresses: vec![address(10).to_vec()],
            event_signatures: vec![sig(101).to_vec()],
        }];

        let firehose_filter = filter.clone().to_firehose_filter();
        assert_eq!(1, firehose_filter.len());

        let firehose_filter: HashMap<_, _> = HashMap::from_iter::<Vec<(String, Any)>>(
            firehose_filter
                .into_iter()
                .map(|any| (any.type_url.clone(), any))
                .collect_vec(),
        );

        let mut combined_filter = &firehose_filter
            .get(COMBINED_FILTER_TYPE_URL)
            .expect("a CombinedFilter")
            .value[..];

        let combined_filter =
            CombinedFilter::decode(&mut combined_filter).expect("combined filter to decode");

        let CombinedFilter {
            log_filters: mut actual_log_filters,
            call_filters: actual_call_filters,
            send_all_block_headers: actual_send_all_block_headers,
        } = combined_filter;

        assert_eq!(0, actual_call_filters.len());

        actual_log_filters.sort_by(|a, b| a.addresses.cmp(&b.addresses));
        for filter in actual_log_filters.iter_mut() {
            filter.event_signatures.sort();
        }
        assert_eq!(expected_log_filters, actual_log_filters);

        assert!(actual_send_all_block_headers);
    }

    #[test]
    fn matching_ethereum_call_filter() {
        let call = |to: Address, input: Vec<u8>| EthereumCall {
            to,
            input: bytes(input),
            ..Default::default()
        };

        let mut filter = EthereumCallFilter {
            contract_addresses_function_signatures: HashMap::from_iter(vec![
                (address(0), (0, HashSet::from_iter(vec![[0u8; 4]]))),
                (address(1), (1, HashSet::from_iter(vec![[1u8; 4]]))),
                (address(2), (2, HashSet::new())),
            ]),
            wildcard_signatures: HashSet::new(),
        };
        let filter2 = EthereumCallFilter {
            contract_addresses_function_signatures: HashMap::from_iter(vec![(
                address(0),
                (0, HashSet::from_iter(vec![[10u8; 4]])),
            )]),
            wildcard_signatures: HashSet::from_iter(vec![[11u8; 4]]),
        };

        assert!(
            !filter.matches(&call(address(2), vec![])),
            "call with empty bytes are always ignore, whatever the condition"
        );

        assert!(
            !filter.matches(&call(address(4), vec![1; 36])),
            "call with incorrect address should be ignored"
        );

        assert!(
            filter.matches(&call(address(1), vec![1; 36])),
            "call with correct address & signature should match"
        );

        assert!(
            filter.matches(&call(address(1), vec![1; 32])),
            "call with correct address & signature, but with incorrect input size should match"
        );

        assert!(
            !filter.matches(&call(address(1), vec![4u8; 36])),
            "call with correct address but incorrect signature for a specific contract filter (i.e. matches some signatures) should be ignored"
        );

        assert!(
            !filter.matches(&call(address(0), vec![11u8; 36])),
            "this signature should not match filter1, this avoid false passes if someone changes the code"
        );
        assert!(
            !filter2.matches(&call(address(1), vec![10u8; 36])),
            "this signature should not match filter2 because the address is not the expected one"
        );
        assert!(
            filter2.matches(&call(address(0), vec![10u8; 36])),
            "this signature should match filter2 on the non wildcard clause"
        );
        assert!(
            filter2.matches(&call(address(0), vec![11u8; 36])),
            "this signature should match filter2 on the wildcard clause"
        );

        // extend filter1 and test the filter 2 stuff again
        filter.extend(filter2);
        assert!(
            filter.matches(&call(address(0), vec![11u8; 36])),
            "this signature should not match filter1, this avoid false passes if someone changes the code"
        );
        assert!(
            !filter.matches(&call(address(1), vec![10u8; 36])),
            "this signature should not match filter2 because the address is not the expected one"
        );
        assert!(
            filter.matches(&call(address(0), vec![10u8; 36])),
            "this signature should match filter2 on the non wildcard clause"
        );
        assert!(
            filter.matches(&call(address(0), vec![11u8; 36])),
            "this signature should match filter2 on the wildcard clause"
        );
    }

    #[test]
    fn extending_ethereum_block_filter_no_found() {
        let mut base = EthereumBlockFilter {
            polling_intervals: HashSet::new(),
            contract_addresses: HashSet::new(),
            trigger_every_block: false,
        };

        let extension = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(1, 3)]),
            contract_addresses: HashSet::from_iter(vec![(10, address(1))]),
            trigger_every_block: false,
        };

        base.extend(extension);

        assert_eq!(
            HashSet::from_iter(vec![(10, address(1))]),
            base.contract_addresses,
        );

        assert_eq!(HashSet::from_iter(vec![(1, 3)]), base.polling_intervals,);
    }

    #[test]
    fn extending_ethereum_block_filter_conflict_includes_one_copy() {
        let mut base = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(3, 3)]),
            contract_addresses: HashSet::from_iter(vec![(10, address(1))]),
            trigger_every_block: false,
        };

        let extension = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(2, 3), (3, 3)]),
            contract_addresses: HashSet::from_iter(vec![(2, address(1))]),
            trigger_every_block: false,
        };

        base.extend(extension);

        assert_eq!(
            HashSet::from_iter(vec![(2, address(1))]),
            base.contract_addresses,
        );

        assert_eq!(
            HashSet::from_iter(vec![(2, 3), (3, 3)]),
            base.polling_intervals,
        );
    }

    #[test]
    fn extending_ethereum_block_filter_conflict_doesnt_include_both_copies() {
        let mut base = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(2, 3)]),
            contract_addresses: HashSet::from_iter(vec![(2, address(1))]),
            trigger_every_block: false,
        };

        let extension = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(3, 3), (2, 3)]),
            contract_addresses: HashSet::from_iter(vec![(10, address(1))]),
            trigger_every_block: false,
        };

        base.extend(extension);

        assert_eq!(
            HashSet::from_iter(vec![(2, address(1))]),
            base.contract_addresses,
        );

        assert_eq!(
            HashSet::from_iter(vec![(2, 3), (3, 3)]),
            base.polling_intervals,
        );
    }

    #[test]
    fn extending_ethereum_block_filter_every_block_in_ext() {
        let mut base = EthereumBlockFilter {
            polling_intervals: HashSet::new(),
            contract_addresses: HashSet::default(),
            trigger_every_block: false,
        };

        let extension = EthereumBlockFilter {
            polling_intervals: HashSet::new(),
            contract_addresses: HashSet::default(),
            trigger_every_block: true,
        };

        base.extend(extension);

        assert!(base.trigger_every_block);
    }

    #[test]
    fn extending_ethereum_block_filter_every_block_in_base_and_merge_contract_addresses_and_polling_intervals()
     {
        let mut base = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(10, 3)]),
            contract_addresses: HashSet::from_iter(vec![(10, address(2))]),
            trigger_every_block: true,
        };

        let extension = EthereumBlockFilter {
            polling_intervals: HashSet::new(),
            contract_addresses: HashSet::from_iter(vec![]),
            trigger_every_block: false,
        };

        base.extend(extension);

        assert!(base.trigger_every_block);
        assert_eq!(
            HashSet::from_iter(vec![(10, address(2))]),
            base.contract_addresses,
        );
        assert_eq!(HashSet::from_iter(vec![(10, 3)]), base.polling_intervals,);
    }

    #[test]
    fn extending_ethereum_block_filter_every_block_in_ext_and_merge_contract_addresses() {
        let mut base = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(10, 3)]),
            contract_addresses: HashSet::from_iter(vec![(10, address(2))]),
            trigger_every_block: false,
        };

        let extension = EthereumBlockFilter {
            polling_intervals: HashSet::from_iter(vec![(10, 3)]),
            contract_addresses: HashSet::from_iter(vec![(10, address(1))]),
            trigger_every_block: true,
        };

        base.extend(extension);

        assert!(base.trigger_every_block);
        assert_eq!(
            HashSet::from_iter(vec![(10, address(2)), (10, address(1))]),
            base.contract_addresses,
        );
        assert_eq!(
            HashSet::from_iter(vec![(10, 3), (10, 3)]),
            base.polling_intervals,
        );
    }

    #[test]
    fn extending_ethereum_call_filter() {
        let mut base = EthereumCallFilter {
            contract_addresses_function_signatures: HashMap::from_iter(vec![
                (address(0), (0, HashSet::from_iter(vec![[0u8; 4]]))),
                (address(1), (1, HashSet::from_iter(vec![[1u8; 4]]))),
            ]),
            wildcard_signatures: HashSet::new(),
        };
        let extension = EthereumCallFilter {
            contract_addresses_function_signatures: HashMap::from_iter(vec![
                (address(0), (2, HashSet::from_iter(vec![[2u8; 4]]))),
                (address(3), (3, HashSet::from_iter(vec![[3u8; 4]]))),
            ]),
            wildcard_signatures: HashSet::new(),
        };
        base.extend(extension);

        assert_eq!(
            base.contract_addresses_function_signatures.get(&address(0)),
            Some(&(0, HashSet::from_iter(vec![[0u8; 4], [2u8; 4]])))
        );
        assert_eq!(
            base.contract_addresses_function_signatures.get(&address(3)),
            Some(&(3, HashSet::from_iter(vec![[3u8; 4]])))
        );
        assert_eq!(
            base.contract_addresses_function_signatures.get(&address(1)),
            Some(&(1, HashSet::from_iter(vec![[1u8; 4]])))
        );
    }

    fn address(value: u64) -> Address {
        Address::left_padding_from(&value.to_be_bytes())
    }

    fn bytes(value: Vec<u8>) -> Bytes {
        Bytes::from(value)
    }
}

// Tests `eth_get_logs_filters` in instances where all events are filtered on by all contracts.
// This represents, for example, the relationship between dynamic data sources and their events.
#[test]
fn complete_log_filter() {
    use std::collections::BTreeSet;

    // Test a few combinations of complete graphs.
    for i in [1, 2] {
        let events: BTreeSet<_> = (0..i).map(|n| B256::from([n as u8; 32])).collect();

        for j in [1, 1000, 2000, 3000] {
            let contracts: BTreeSet<_> = (0..j).map(|n| Address::from([n as u8; 20])).collect();

            // Construct the complete bipartite graph with i events and j contracts.
            let mut filter = EthereumLogFilter::default();
            for &contract in &contracts {
                for &event in &events {
                    filter.contracts_and_events_graph.or_add_edge(
                        LogFilterNode::Contract(contract),
                        LogFilterNode::Event(event),
                        false,
                    );
                }
            }

            // Run `eth_get_logs_filters`, which is what we want to test.
            let logs_filters: Vec<_> = filter
                .eth_get_logs_filters(ENV_VARS.get_logs_max_contracts)
                .collect();

            // Assert that a contract or event is filtered on iff it was present in the graph.
            assert_eq!(
                logs_filters
                    .iter()
                    .flat_map(|l| l.contracts.iter())
                    .copied()
                    .collect::<BTreeSet<_>>(),
                contracts
            );
            assert_eq!(
                logs_filters
                    .iter()
                    .flat_map(|l| l.event_signatures.iter())
                    .copied()
                    .collect::<BTreeSet<_>>(),
                events
            );

            // Assert that chunking works.
            for filter in logs_filters {
                assert!(filter.contracts.len() <= ENV_VARS.get_logs_max_contracts);
            }
        }
    }
}

#[test]
fn test_call_filter_first_signature_not_lost() {
    use crate::adapter::{EthereumCallFilter, FunctionSelector};
    use alloy::primitives::Address;

    let addr = Address::left_padding_from(&1u64.to_be_bytes());
    let sig1: FunctionSelector = [0xaa, 0xbb, 0xcc, 0xdd];
    let sig2: FunctionSelector = [0x11, 0x22, 0x33, 0x44];

    let filter: EthereumCallFilter = vec![(100i32, addr, sig1), (100i32, addr, sig2)]
        .into_iter()
        .collect();

    let (_, sigs) = filter
        .contract_addresses_function_signatures
        .get(&addr)
        .unwrap();
    assert_eq!(sigs.len(), 2);
    assert!(sigs.contains(&sig1));
    assert!(sigs.contains(&sig2));
}

#[test]
fn log_filter_require_transacion_receipt_method() {
    let address = |value: u64| Address::left_padding_from(&value.to_be_bytes());
    let b256 = |value: u64| B256::left_padding_from(&value.to_be_bytes());

    // test data
    let event_signature_a = b256(0);
    let event_signature_b = b256(1);
    let event_signature_c = b256(2);
    let contract_a = address(3);
    let contract_b = address(4);
    let contract_c = address(5);

    let wildcard_event_with_receipt = b256(6);
    let wildcard_event_without_receipt = b256(7);

    let alien_event_signature = b256(8); // those will not be inserted in the graph
    let alien_contract_address = address(9);

    // test graph nodes
    let event_a_node = LogFilterNode::Event(event_signature_a);
    let event_b_node = LogFilterNode::Event(event_signature_b);
    let event_c_node = LogFilterNode::Event(event_signature_c);
    let contract_a_node = LogFilterNode::Contract(contract_a);
    let contract_b_node = LogFilterNode::Contract(contract_b);
    let contract_c_node = LogFilterNode::Contract(contract_c);

    // build test graph with the following layout:
    //
    // ```dot
    // graph bipartite {
    //
    //     // conected and require a receipt
    //     event_a -- contract_a [ receipt=true  ]
    //     event_b -- contract_b [ receipt=true  ]
    //     event_c -- contract_c [ receipt=true  ]
    //
    //     // connected but don't require a receipt
    //     event_a -- contract_b [ receipt=false ]
    //     event_b -- contract_a [ receipt=false ]
    // }
    // ```
    let mut filter = EthereumLogFilter::default();
    filter
        .contracts_and_events_graph
        .or_add_edge(event_a_node, contract_a_node, true);
    filter
        .contracts_and_events_graph
        .or_add_edge(event_b_node, contract_b_node, true);
    filter
        .contracts_and_events_graph
        .or_add_edge(event_a_node, contract_b_node, false);
    filter
        .contracts_and_events_graph
        .or_add_edge(event_b_node, contract_a_node, false);
    filter
        .contracts_and_events_graph
        .or_add_edge(event_c_node, contract_c_node, true);
    filter
        .wildcard_events
        .or_insert(wildcard_event_with_receipt, true);
    filter
        .wildcard_events
        .or_insert(wildcard_event_without_receipt, false);

    let empty_vec: Vec<B256> = vec![];

    // connected contracts and events graph
    assert!(filter.requires_transaction_receipt(&event_signature_a, Some(&contract_a), &empty_vec));
    assert!(filter.requires_transaction_receipt(&event_signature_b, Some(&contract_b), &empty_vec));
    assert!(filter.requires_transaction_receipt(&event_signature_c, Some(&contract_c), &empty_vec));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_a,
        Some(&contract_b),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_b,
        Some(&contract_a),
        &empty_vec
    ));

    // Event C and Contract C are not connected to the other events and contracts
    assert!(!filter.requires_transaction_receipt(
        &event_signature_a,
        Some(&contract_c),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_b,
        Some(&contract_c),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_c,
        Some(&contract_a),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_c,
        Some(&contract_b),
        &empty_vec
    ));

    // Wildcard events
    assert!(filter.requires_transaction_receipt(&wildcard_event_with_receipt, None, &empty_vec));
    assert!(!filter.requires_transaction_receipt(
        &wildcard_event_without_receipt,
        None,
        &empty_vec
    ));

    // Alien events and contracts always return false
    assert!(!filter.requires_transaction_receipt(
        &alien_event_signature,
        Some(&alien_contract_address),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(&alien_event_signature, None, &empty_vec),);
    assert!(!filter.requires_transaction_receipt(
        &alien_event_signature,
        Some(&contract_a),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &alien_event_signature,
        Some(&contract_b),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &alien_event_signature,
        Some(&contract_c),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_a,
        Some(&alien_contract_address),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_b,
        Some(&alien_contract_address),
        &empty_vec
    ));
    assert!(!filter.requires_transaction_receipt(
        &event_signature_c,
        Some(&alien_contract_address),
        &empty_vec
    ));
}

// Tests that `EthereumLogFilter` OR-merges per-handler `receipt` flags across
// every insertion site (`from_data_sources`, `from_mapping`, `extend`).

#[cfg(test)]
fn receipt_merge_test_addr(n: u64) -> Address {
    Address::left_padding_from(&n.to_be_bytes())
}

#[cfg(test)]
fn receipt_merge_test_sig(n: u64) -> B256 {
    B256::left_padding_from(&n.to_be_bytes())
}

#[cfg(test)]
fn receipt_merge_test_mock_abi() -> std::sync::Arc<graph::data_source::common::MappingABI> {
    std::sync::Arc::new(graph::data_source::common::MappingABI {
        name: "mock_abi".to_string(),
        contract: abi::JsonAbi::new(),
    })
}

#[cfg(test)]
fn receipt_merge_test_event_handler(
    sig: B256,
    topic1: Option<Vec<B256>>,
    topic2: Option<Vec<B256>>,
    topic3: Option<Vec<B256>>,
    receipt: bool,
) -> crate::data_source::MappingEventHandler {
    crate::data_source::MappingEventHandler {
        event: "Event()".to_string(),
        topic0: Some(sig),
        topic1,
        topic2,
        topic3,
        handler: "handleEvent".to_string(),
        receipt,
        calls: graph::data_source::common::CallDecls::default(),
    }
}

#[cfg(test)]
fn receipt_merge_test_mapping(
    handlers: Vec<crate::data_source::MappingEventHandler>,
) -> crate::Mapping {
    crate::Mapping {
        kind: "ethereum/events".to_string(),
        api_version: semver::Version::new(0, 0, 7),
        language: "wasm/assemblyscript".to_string(),
        entities: vec![],
        abis: vec![receipt_merge_test_mock_abi()],
        block_handlers: vec![],
        call_handlers: vec![],
        event_handlers: handlers,
        runtime: std::sync::Arc::new(vec![]),
        link: graph::prelude::Link {
            link: "test".to_string(),
        },
    }
}

#[cfg(test)]
fn receipt_merge_test_data_source(
    address: Option<Address>,
    handlers: Vec<crate::data_source::MappingEventHandler>,
) -> crate::data_source::DataSource {
    crate::data_source::DataSource {
        kind: "ethereum/contract".to_string(),
        network: Some("test".to_string()),
        name: "Test".to_string(),
        manifest_idx: 0,
        address,
        start_block: 0,
        end_block: None,
        mapping: receipt_merge_test_mapping(handlers),
        context: std::sync::Arc::new(None),
        creation_block: None,
        contract_abi: receipt_merge_test_mock_abi(),
    }
}

/// Run two data sources with `receipt: true` and `receipt: false` at the
/// same effective filter key through `from_data_sources` and assert the
/// merged filter still requires a transaction receipt. Runs both
/// declaration orders so order-independence is verified per variant.
#[cfg(test)]
fn assert_from_data_sources_or_merges(
    label: &str,
    address: Option<Address>,
    topic1: Option<Vec<B256>>,
    log_topics: &[B256],
) {
    let event_sig = receipt_merge_test_sig(100);
    let ds_yes = receipt_merge_test_data_source(
        address,
        vec![receipt_merge_test_event_handler(
            event_sig,
            topic1.clone(),
            None,
            None,
            true,
        )],
    );
    let ds_no = receipt_merge_test_data_source(
        address,
        vec![receipt_merge_test_event_handler(
            event_sig,
            topic1.clone(),
            None,
            None,
            false,
        )],
    );

    for (order, dss) in [("yes,no", [&ds_yes, &ds_no]), ("no,yes", [&ds_no, &ds_yes])] {
        let filter = EthereumLogFilter::from_data_sources(dss);
        assert!(
            filter.requires_transaction_receipt(&event_sig, address.as_ref(), log_topics),
            "{label} ({order}): receipt:true must survive a later receipt:false",
        );
    }
}

/// Build two filters via `from_data_sources`, each with one handler at the
/// same effective key but with opposite receipt flags, then merge them via
/// `extend` and assert the merged filter still requires a transaction
/// receipt. Runs both extend directions so order-independence is verified
/// per variant.
#[cfg(test)]
fn assert_extend_or_merges(
    label: &str,
    address: Option<Address>,
    topic1: Option<Vec<B256>>,
    log_topics: &[B256],
) {
    let event_sig = receipt_merge_test_sig(105);
    let ds_yes = receipt_merge_test_data_source(
        address,
        vec![receipt_merge_test_event_handler(
            event_sig,
            topic1.clone(),
            None,
            None,
            true,
        )],
    );
    let ds_no = receipt_merge_test_data_source(
        address,
        vec![receipt_merge_test_event_handler(
            event_sig,
            topic1.clone(),
            None,
            None,
            false,
        )],
    );

    for (order, base, ext) in [
        ("yes.extend(no)", &ds_yes, &ds_no),
        ("no.extend(yes)", &ds_no, &ds_yes),
    ] {
        let mut filter = EthereumLogFilter::from_data_sources([base]);
        filter.extend(EthereumLogFilter::from_data_sources([ext]));
        assert!(
            filter.requires_transaction_receipt(&event_sig, address.as_ref(), log_topics),
            "{label} ({order}): extend must OR-merge",
        );
    }
}

#[test]
fn from_data_sources_or_merges_at_every_insertion_site() {
    let contract = receipt_merge_test_addr(1);
    let event_sig = receipt_merge_test_sig(100);
    let topic = receipt_merge_test_sig(200);
    let with_topic = vec![event_sig, topic];

    // Each case maps to one arm of the `match ds.address` in `from_data_sources`.
    assert_from_data_sources_or_merges("graph edge", Some(contract), None, &[]);
    assert_from_data_sources_or_merges(
        "addressed topics",
        Some(contract),
        Some(vec![topic]),
        &with_topic,
    );
    assert_from_data_sources_or_merges("wildcard", None, None, &[]);
    assert_from_data_sources_or_merges("wildcard topics", None, Some(vec![topic]), &with_topic);
}

#[test]
fn from_mapping_or_merges_via_extend() {
    // Two templates handling the same event signature with different receipt
    // flags merged via `from_mapping` + `extend`.
    let event_sig = receipt_merge_test_sig(104);

    let mapping_yes = receipt_merge_test_mapping(vec![receipt_merge_test_event_handler(
        event_sig, None, None, None, true,
    )]);
    let mapping_no = receipt_merge_test_mapping(vec![receipt_merge_test_event_handler(
        event_sig, None, None, None, false,
    )]);

    let mut filter = EthereumLogFilter::from_mapping(&mapping_yes);
    filter.extend(EthereumLogFilter::from_mapping(&mapping_no));

    assert!(filter.requires_transaction_receipt(&event_sig, None, &[]));
}

#[test]
fn extend_or_merges_at_every_collection() {
    let contract = receipt_merge_test_addr(5);
    let event_sig = receipt_merge_test_sig(105);
    let topic = receipt_merge_test_sig(203);
    let with_topic = vec![event_sig, topic];

    assert_extend_or_merges("graph edge", Some(contract), None, &[]);
    assert_extend_or_merges(
        "addressed topics",
        Some(contract),
        Some(vec![topic]),
        &with_topic,
    );
    assert_extend_or_merges("wildcard", None, None, &[]);
    assert_extend_or_merges("wildcard topics", None, Some(vec![topic]), &with_topic);
}

#[test]
fn requires_transaction_receipt_has_or_semantics_across_handlers() {
    // `requires_transaction_receipt` must return true iff at least one handler
    // at the key declared `receipt: true`, regardless of declaration order.
    let event_sig = receipt_merge_test_sig(108);

    for flags in [
        vec![false],
        vec![true],
        vec![true, false],
        vec![false, true],
        vec![false, false, true],
        vec![true, false, false],
        vec![false, true, false],
        vec![true, true, false],
        vec![false, false, false],
    ] {
        let dss: Vec<_> = flags
            .iter()
            .map(|&r| {
                receipt_merge_test_data_source(
                    None,
                    vec![receipt_merge_test_event_handler(
                        event_sig, None, None, None, r,
                    )],
                )
            })
            .collect();
        let filter = EthereumLogFilter::from_data_sources(dss.iter());

        let any_requires_receipt = flags.iter().any(|&r| r);
        assert_eq!(
            filter.requires_transaction_receipt(&event_sig, None, &[]),
            any_requires_receipt,
            "flag sequence {flags:?}",
        );
    }
}

#[test]
fn log_triggers_carry_the_same_receipts_in_range_scans_and_near_the_chain_head() {
    use crate::ethereum_adapter::{log_triggers_with_receipts, parse_log_triggers};
    use crate::trigger::EthereumTrigger;
    use graph::components::ethereum::{AnyTransactionReceiptBare, EthereumBlock};
    use graph::prelude::serde_json::json;

    let address = |value: u64| Address::left_padding_from(&value.to_be_bytes());
    let b256 = |value: u64| B256::left_padding_from(&value.to_be_bytes());
    let contract = address(1);
    let event_with_receipt = b256(2);
    let event_without_receipt = b256(3);
    let tx_hash = b256(4);
    let block_hash = b256(5);
    let topic1 = b256(6);

    // 1 transaction that emits both events.
    let logs_json = json!(
        [event_with_receipt, event_without_receipt]
            .iter()
            .enumerate()
            .map(|(index, event)| json!({
                "address": contract,
                "topics": [event, topic1],
                "data": "0x",
                "blockHash": block_hash,
                "blockNumber": "0x1",
                "transactionHash": tx_hash,
                "transactionIndex": "0x0",
                "logIndex": format!("0x{index:x}"),
                "removed": false,
            }))
            .collect::<Vec<_>>()
    );
    let receipt: AnyTransactionReceiptBare = serde_json::from_value(json!({
        "type": "0x2",
        "status": "0x1",
        "cumulativeGasUsed": "0x5208",
        "gasUsed": "0x5208",
        "effectiveGasPrice": "0x1",
        "logs": logs_json,
        "logsBloom": format!("0x{}", "00".repeat(256)),
        "transactionHash": tx_hash,
        "transactionIndex": "0x0",
        "blockHash": block_hash,
        "blockNumber": "0x1",
        "from": address(7),
        "to": contract,
        "contractAddress": null,
    }))
    .unwrap();
    let receipt = Arc::new(receipt);
    let logs: Vec<Log> = serde_json::from_value(logs_json).unwrap();
    let block = EthereumBlock {
        transaction_receipts: vec![receipt.clone()],
        ..Default::default()
    };
    let receipts_by_hash = HashMap::from([(tx_hash, receipt.clone())]);

    let has_receipt = |triggers: Vec<EthereumTrigger>| -> Vec<bool> {
        triggers
            .iter()
            .map(|trigger| match trigger {
                EthereumTrigger::Log(log) => log.receipt().is_some(),
                other => panic!("expected a log trigger, got {other:?}"),
            })
            .collect()
    };

    // A handler for each event, declared each way a manifest can, and only the first with
    // `receipt: true`.
    let declare_both = |declare: &dyn Fn(&mut EthereumLogFilter, B256, bool)| {
        let mut filter = EthereumLogFilter::default();
        declare(&mut filter, event_with_receipt, true);
        declare(&mut filter, event_without_receipt, false);
        filter
    };
    let filters = [
        (
            "contract and event",
            declare_both(&|filter, event, receipt| {
                filter.contracts_and_events_graph.or_add_edge(
                    LogFilterNode::Contract(contract),
                    LogFilterNode::Event(event),
                    receipt,
                )
            }),
        ),
        (
            "wildcard event",
            declare_both(&|filter, event, receipt| {
                filter.wildcard_events.or_insert(event, receipt)
            }),
        ),
        (
            "topic filter",
            declare_both(&|filter, event, receipt| {
                filter.events_with_topic_filters.or_insert(
                    EventSignatureWithTopics::new(
                        Some(contract),
                        event,
                        Some(vec![topic1]),
                        None,
                        None,
                    ),
                    receipt,
                )
            }),
        ),
    ];

    for (kind, filter) in filters {
        // Near the chain head, log triggers come from the block's receipts.
        let near_head = has_receipt(parse_log_triggers(&filter, &block));
        assert_eq!(near_head, vec![true, false], "{kind}");

        // In a range scan, they come from `eth_getLogs` and the receipts fetched for them.
        let range_scan = has_receipt(log_triggers_with_receipts(
            &filter,
            logs.clone(),
            &receipts_by_hash,
        ));
        assert_eq!(range_scan, near_head, "{kind}");
    }
}
