/**
 * Write-time delay routing: delayed messages are routed into a dedicated per-bucket
 * managed-ledger storage instead of the data ledger and rewritten to the topic's tail when due.
 */
package org.apache.pulsar.broker.delayed.routing;
