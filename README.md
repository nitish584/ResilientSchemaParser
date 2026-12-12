Resilient Webhook Pipeline -- Schema Drift Detection and Ordered Processing
1. Overview
This project demonstrates a resilient .NET webhook processor that
extracts business-critical data from third-party JSON payloads without
allowing changes to non-essential fields to interrupt processing.

The integration receives webhook payloads containing three critical
root-level fields: CustomerId, SubscriptionStatus, and
TotalAmount.

The provider may change the shape or data types of optional nested
fields, such as metadata.zipCode and metadata.notes. The processor
validates this metadata separately, reports schema drift, and still
returns valid critical data.

The primary objectives are:
- Extract critical fields into a strongly typed C# model.
- Detect schema drift in non-essential metadata.
- Capture the raw JSON of a metadata node that fails validation.
- Preserve critical business data when optional metadata is invalid.
- Process events for the same CustomerId sequentially.
- Process different customers concurrently, subject to a configurable
  concurrency limit.
2. Technology Stack
- C#
- .NET 8
- System.Text.Json
- JsonDocument and JsonElement
- Strict JsonSerializer options
- System.Threading.Channels
- ConcurrentDictionary
- ConcurrentBag
- SemaphoreSlim
- Async/Await
3. Architecture and Approach
The solution separates critical-field extraction from optional-metadata
validation.
Critical Data Extraction
The processor uses JsonDocument to read the root JSON object and
independently validate the three required fields:
- CustomerId must be a non-empty string.
- SubscriptionStatus must be a non-empty string.
- TotalAmount must be a valid JSON number that can be represented as
  a decimal.
The extracted values are returned in the strongly typed
CriticalWebhookData record.
Optional Metadata Validation
The optional metadata node is validated separately by deserializing it
into a StrictMetadata model.

The serializer options enable case-insensitive property matching and
reject unmapped properties. Type mismatches and unknown metadata
properties therefore cause metadata validation to fail.

When validation fails, the processor captures the raw metadata node
using JsonElement.GetRawText(), records the validation reason, emits a
schema-drift warning, and returns the critical data together with drift
details in WebhookProcessingResult.

This prevents non-essential schema changes from causing otherwise valid
critical business data to be discarded.
Why This Approach?
JsonDocument provides efficient, read-only access to the stable root
fields without requiring the entire vendor payload to match one rigid
model.

A dedicated metadata DTO keeps the expected optional schema explicit and
makes type validation reusable and maintainable. Keeping these
operations separate isolates vendor schema volatility from the internal
business model.
4. Processing Flow
1. The processor receives a webhook JSON payload.
2. It parses the JSON and verifies that the root is an object.
3. It extracts and validates CustomerId, SubscriptionStatus, and
   TotalAmount.
4. It validates metadata against the expected StrictMetadata
   contract.
5. If metadata validation fails, it captures the raw node and emits a
   schema-drift warning.
6. It returns the critical data and schema-drift status to the caller.
7. For batch processing, payloads are routed to a channel associated
   with their CustomerId.
8. Each customer channel has a single reader, so its events are handled
   sequentially.
9. Different customer channels can be consumed concurrently, up to
   maxConcurrentCustomers.
Example Standard Payload
{
  "CustomerId": "CUST-999",
  "SubscriptionStatus": "Active",
  "TotalAmount": 150.50,
  "metadata": {
    "zipCode": 12345,
    "notes": "New user"
  }
}
Expected behavior: all critical fields are returned and no schema-drift
warning is generated.
Example Drifted Payload
{
  "CustomerId": "CUST-999",
  "SubscriptionStatus": "Active",
  "TotalAmount": 150.50,
  "metadata": {
    "zipCode": "12345-678",
    "notes": ["New user", "VIP"]
  }
}
Expected behavior:
- Critical fields are returned successfully.
- HasSchemaDrift is true.
- The raw metadata JSON is included in DriftedMetadataRawJson.
- A schema-drift warning contains the validation reason and raw
  metadata node.
5. Error Handling and Resilience
Critical Field Validation
Missing or invalid critical fields prevent creation of a valid
CriticalWebhookData result. Invalid JSON is rejected during parsing.
Optional Metadata Failure
Metadata validation errors are handled independently. They generate a
warning and are represented in the processing result; they do not
discard valid critical fields.

A missing metadata property or metadata: null is treated as absent
optional metadata. The current StrictMetadata model also permits
zipCode and notes to be absent.
Batch Processing
The batch processor uses a single-reader channel per customer and limits
the number of concurrently active customer consumers with
SemaphoreSlim.

The current sample does not implement retries or a dead-letter queue.
Exceptions from the downstream handler propagate out of the batch
operation. A production implementation should isolate failures per
message and add an explicit retry and dead-letter policy.
6. Scalability Considerations
Parallel Processing
Events for one customer are processed sequentially by that customer's
channel reader. Different customer channels can be processed
concurrently, controlled by maxConcurrentCustomers.
Ordering Scope
Events are enqueued in the order the input enumerable is consumed. This
preserves per-customer order within a single batch invocation. It does
not guarantee ordering across separate invocations, multiple application
instances, or events that arrive out of source order.
Production Scaling
For higher-volume workloads, the design can be extended with:
- Bounded Channels: Apply backpressure and limit in-memory queued
  messages.
- Azure Service Bus: Use sessions with CustomerId as the session
  identifier to preserve per-customer ordering.
- Kafka: Use CustomerId as the partition key so events for the
  same customer are assigned to the same partition.
- Distributed Processing: Use broker-managed partition or session
  ownership when running multiple application instances.
- Operational Resilience: Add structured logging, metrics,
  retries, dead-letter handling, graceful shutdown, and
  cancellation-aware queue draining.
The current implementation uses in-memory, unbounded channels, so queued
messages are not durable across process restarts. A durable messaging
platform is recommended when message persistence and cross-instance
coordination are required.
