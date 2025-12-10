use crate::relay_util::{BoxedModuleSender, ModuleProxy};
use module_system::Handler;
use std::future::Future;
use std::pin::Pin;

use tokio::sync::oneshot::Sender;
use uuid::Uuid;

// As always, you should not modify the public types unless explicitly asked!

#[derive(Copy, Clone, Eq, PartialEq, Hash, Ord, PartialOrd, Debug)]
pub(crate) enum ProductType {
    Electronics,
    Toys,
    Books,
}

#[derive(Clone)]
pub(crate) struct StoreMsg {
    sender: BoxedModuleSender<DistributedStore>,
    content: StoreMsgContent,
}

#[derive(Clone, Debug)]
pub(crate) enum StoreMsgContent {
    /// Transaction Manager initiates voting for the transaction.
    RequestVote(Transaction),
    /// If every process is ok with transaction, TM issues commit.
    Commit,
    /// System-wide abort.
    Abort,
}

#[derive(Clone)]
pub(crate) struct NodeMsg {
    content: NodeMsgContent,
}

#[derive(Clone, Debug)]
pub(crate) enum NodeMsgContent {
    /// Process replies to TM whether it can/cannot commit the transaction.
    RequestVoteResponse(TwoPhaseResult),
    /// Process acknowledges to TM committing/aborting the transaction.
    FinalizationAck,
}

pub(crate) struct TransactionMessage {
    /// Request to change price.
    pub(crate) transaction: Transaction,

    /// Called after 2PC completes (i.e., the transaction was decided to be
    /// committed/aborted by `DistributedStore`). This must be called after responses
    /// from all processes acknowledging commit or abort are collected.
    #[allow(clippy::type_complexity, reason = "Single use")]
    pub(crate) completed_callback:
        Box<dyn FnOnce(TwoPhaseResult) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum TwoPhaseResult {
    Ok,
    Abort,
}

#[derive(Copy, Clone, Debug)]
pub(crate) struct Product {
    pub(crate) identifier: Uuid,
    pub(crate) pr_type: ProductType,
    pub(crate) price: u64,
}

#[derive(Copy, Clone, Debug)]
pub(crate) struct Transaction {
    pub(crate) pr_type: ProductType,
    pub(crate) shift: i32,
}

#[derive(Debug)]
pub(crate) struct ProductPriceQuery {
    pub(crate) product_ident: Uuid,
    pub(crate) result_sender: Sender<ProductPrice>,
}

#[derive(Copy, Clone, Debug)]
pub(crate) struct ProductPrice(pub(crate) Option<u64>);

/// Message which disables a node. Used for testing.
pub(crate) struct Disable;

struct CurrentTransaction {
    ack_count: u32,
    wants_abort: bool,
    on_complete: Box<dyn FnOnce(TwoPhaseResult) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>,
}
/// `DistributedStore`.
/// This structure serves as TM.
pub(crate) struct DistributedStore {
    nodes: Vec<BoxedModuleSender<Node>>,
    self_ref: BoxedModuleSender<Self>,
    // None means there is no currently ongoing transaction
    current_transaction: Option<CurrentTransaction>,
}

impl DistributedStore {
    pub(crate) fn new(
        nodes: Vec<BoxedModuleSender<Node>>,
        self_ref: BoxedModuleSender<Self>,
    ) -> Self {
        DistributedStore { 
            nodes,
            self_ref,
            current_transaction: None, 
        }
    }
}

/// Node of `DistributedStore`.
/// This structure serves as a process of the distributed system.
// Add any fields you need.
pub(crate) struct Node {
    products: Vec<Product>,
    pending_transaction: Option<Transaction>,
    enabled: bool,
}

impl Node {
    pub(crate) fn new(products: Vec<Product>) -> Self {
        Self {
            products,
            pending_transaction: None,
            enabled: true,
        }
    }
}

#[async_trait::async_trait]
impl Handler<TransactionMessage> for DistributedStore {
    async fn handle(&mut self, msg: TransactionMessage) {
        let current_transaction = CurrentTransaction{
            ack_count: 0,
            wants_abort: false,
            on_complete: msg.completed_callback,
        };

        self.current_transaction = Some(current_transaction);

        for node in &mut self.nodes {
            let store_msg = StoreMsg{
                sender: self.self_ref.clone(),
                content: StoreMsgContent::RequestVote(
                    msg.transaction
                ),
            };

            node.send(store_msg).await;
        }        

    }
}

#[async_trait::async_trait]
impl Handler<NodeMsg> for DistributedStore {
    async fn handle(&mut self, msg: NodeMsg) {

        // if let Some(tx) = &mut self.current_transaction {
        if let Some(mut tx) = self.current_transaction.take() {
            match msg.content {
                NodeMsgContent::RequestVoteResponse(vote) => {
                    tx.ack_count+=1;
                    if let TwoPhaseResult::Abort = vote {
                        tx.wants_abort = true;
                    }

                    if tx.ack_count as usize == self.nodes.len() {
                        let decision = match tx.wants_abort {
                            true => {
                                TwoPhaseResult::Abort
                            },
                            false => {
                                TwoPhaseResult::Ok
                            }
                        };

                        let content = match decision {
                            TwoPhaseResult::Ok => StoreMsgContent::Commit,
                            TwoPhaseResult::Abort => StoreMsgContent::Abort,
                        };

                        // sending content to all nodes
                        for node in &mut self.nodes {
                            let store_msg = StoreMsg{
                                sender: self.self_ref.clone(),
                                content: content.clone(),
                            };
                
                            node.send(store_msg).await;
                        }        

                        tx.ack_count = 0;
                    }

                    self.current_transaction = Some(tx);
                },
                NodeMsgContent::FinalizationAck => {
                    tx.ack_count+=1;

                    if tx.ack_count as usize == self.nodes.len() {

                        let decision = match tx.wants_abort {
                            true => {
                                TwoPhaseResult::Abort
                            },
                            false => {
                                TwoPhaseResult::Ok
                            }
                        };

                        (tx.on_complete)(decision).await;

                        tx.ack_count = 0;
                    }else{
                        self.current_transaction = Some(tx);
                    }

                }
            }
        }

    }
}

#[async_trait::async_trait]
impl Handler<StoreMsg> for Node {
    async fn handle(&mut self, msg: StoreMsg) {
        if self.enabled {
            let mut sender = msg.sender;
            match msg.content {
                StoreMsgContent::RequestVote(tx) => {
                    let mut price_equal_or_less_than_zero: bool = false;
                    for product in &self.products {
                        if product.pr_type == tx.pr_type {
                            if (product.price as i128 ) + (tx.shift as i128) <= 0 {
                                price_equal_or_less_than_zero = true;
                                break;
                            }
                        }
                    }

                    if price_equal_or_less_than_zero {
                        let response_msg = NodeMsg{
                            content: NodeMsgContent::RequestVoteResponse(TwoPhaseResult::Abort)
                        };
                        sender.send(response_msg).await;
                    }else{
                        // a new price is greater than 0
                        self.pending_transaction = Some(tx);
                        let response_msg = NodeMsg{
                            content: NodeMsgContent::RequestVoteResponse(TwoPhaseResult::Ok),
                        };

                        sender.send(response_msg).await;
                    }
                },
                StoreMsgContent::Commit => {
                    if let Some(tx) = self.pending_transaction.take() {
                        for product in & mut self.products {
                            if product.pr_type == tx.pr_type {
                                product.price = (product.price as i128  + tx.shift as i128) as u64;
                            }
                        }
                    }
                    
                    let response_msg = NodeMsg{
                        content: NodeMsgContent::FinalizationAck
                    };
                    sender.send(response_msg).await;
                },
                StoreMsgContent::Abort => {
                    // remove pending transaction
                    let _ = self.pending_transaction.take();
                    let response_msg = NodeMsg{
                        content: NodeMsgContent::FinalizationAck
                    };

                    sender.send(response_msg).await;
                }
            }

        }
    }
}

#[async_trait::async_trait]
impl Handler<ProductPriceQuery> for Node {
    async fn handle(&mut self, msg: ProductPriceQuery) {
        if self.enabled {
            for product in &self.products {
                if product.identifier == msg.product_ident {
                    let product_price = ProductPrice(Some(product.price));
                    msg.result_sender.send(product_price).unwrap();
                    return;
                }
            }

            let product_price = ProductPrice(None);
            msg.result_sender.send(product_price).unwrap();
        }
    }
}

#[async_trait::async_trait]
impl Handler<Disable> for Node {
    async fn handle(&mut self, _msg: Disable) {
        self.enabled = false;
    }
}
