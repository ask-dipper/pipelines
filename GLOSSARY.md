# Analytics Platform glossary

Shared meanings for platform requirements and analytical data contracts.

## Language

**Mart**:
A published business-facing dataset with documented meaning, row grain, and keys.
A mart may retain detailed records or contain aggregates.

**Row grain**:
What one row represents in a dataset, including the distinctions needed to tell
two legitimate records apart.

**Model declaration**:
The documented purpose, owner, row grain, and keys that every transformation
model states, or its reason for having no unique key. It describes a model
without promising consumers that it will stay stable.
_Avoid_: Model contract

**Mart contract**:
The published interface of a mart: its relation, columns, types, row grain,
keys, and required checks. Consumers may depend on it.
_Avoid_: Model contract, contract (unqualified)

**Connector**:
The external system a client reads from, such as Shopify. Several sources
can share one connector and its credentials.

**Source**:
A set of related tables a client can enable and schedule together, such as
Shopify orders. Each source writes its own raw dataset for each connection.

**Named connection**:
A named account of a connector. Two sources using the same connection share
credentials and keep separate load histories.

**Source identity**:
An entity's identity within a named source, including the scope needed to make
it unique. A Shopify order's source identity includes its shop.

**Analytical identity**:
An identity a mart defines for a business entity. Its relationship to source
identities is explicit; combining records from multiple sources requires a
specified mapping.

**Order contact**:
The email, phone, and billing and shipping addresses most recently recorded on
an order. Editable after checkout, so it is not a checkout snapshot.
_Avoid_: Customer details, customer contact

**Customer profile**:
A customer's current details in Shopify, which can change without any change
to their orders.
_Avoid_: Customer record, order contact

**SKU**:
A stock keeping unit: a merchant's identifier for an item. It is distinct
from the source identity of a product or variant.

**Order-date basis**:
The reporting-zone date of the order's processing time, or its creation time
if Shopify provides no processing time. It is distinct from a refund's date.

**Refunded quantity**:
Units explicitly associated with a line-item refund. A monetary adjustment alone
does not establish refunded units or a physical return.

**Returned quantity**:
Units physically returned, supported by return evidence. A refund does not by
itself establish a physical return.

**Maximum data age**:
At any query time, the maximum permitted delay between an in-scope source change
and its visibility in the consumer's queryable dataset, including all intervening
delays. A 30-minute limit means changes more than 30 minutes old must already be
reflected; historical records may remain regardless of their creation date.
This is a dataset or consumer expectation, separate from extraction duration
and scheduling frequency.

**Windowed table**:
A table read for a time interval using a field such as the last update time.
A key missing from that interval alone says nothing about deletion.

**Snapshot table**:
A table read in full at a point in time, regardless of the requested interval.
A client can keep just the latest snapshot or retain earlier copies when the
source supports it.

**Pruning snapshot**:
A snapshot of all current keys of a windowed table. It identifies rows to
remove when their keys disappear from the source.

**Source coverage cutoff**:
The time through which a dataset is established to reflect in-scope
source changes under its declared completeness contract. It is distinct from the
newest record timestamp or the time the last job finished.

**Cadence**:
How often a scheduled load runs, as a client names it in `client.yaml`:
`every_5_minutes`, `every_15_minutes`, `every_30_minutes`, `hourly`, `daily`
or `weekly`. It says nothing about how old data may be.
_Avoid_: Cron, frequency

**Lane**:
The fastest cadence a source's load can run at for most brands, set by the
toolkit with a reason. A client may choose that cadence or a slower one. A lane
is an estimate of what the load and its source tolerate, separate from maximum
data age.
_Avoid_: Default schedule

**Audit schedule**:
A toolkit-defined companion schedule paired with a source's refresh schedule
to run its required multi-day lookback, slow snapshot sweep, or delete
pruning. Its cadence follows from the source and refresh cadence; a client
may name its time of day. It starts on and runs only while the refresh
schedule is on.
_Avoid_: Reconciliation cron, cleanup job
