using System;
using System.Text;
using System.Threading.Tasks;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Processor;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;

namespace AzureRealtimeStreaming
{
    public class EventProcessor
    {
        private readonly ILogger<EventProcessor> _logger;
        private readonly EventProcessorClient _processor;
        private readonly string _connectionString;
        private readonly string _eventHubName;
        private readonly string _consumerGroup;

        public EventProcessor(ILogger<EventProcessor> logger, string connectionString, string eventHubName, string consumerGroup)
        {
            _logger = logger;
            _connectionString = connectionString;
            _eventHubName = eventHubName;
            _consumerGroup = consumerGroup;
            
            _processor = new EventProcessorClient(
                new BlobContainerClient(connectionString, "checkpoints"),
                consumerGroup,
                connectionString,
                eventHubName);
        }

        public async Task StartProcessingAsync()
        {
            _processor.ProcessEventAsync += ProcessEventHandler;
            _processor.ProcessErrorAsync += ProcessErrorHandler;

            await _processor.StartProcessingAsync();
            _logger.LogInformation("Event processor started");
        }

        private async Task ProcessEventHandler(ProcessEventArgs eventArgs)
        {
            try
            {
                var eventData = eventArgs.Data;
                var eventBody = Encoding.UTF8.GetString(eventData.Body.ToArray());
                
                _logger.LogInformation($"Processing event: {eventBody}");

                // Deserialize event data
                var streamingEvent = JsonConvert.DeserializeObject<StreamingEvent>(eventBody);
                
                // Process the event
                await ProcessStreamingEvent(streamingEvent);
                
                // Update checkpoint
                await eventArgs.UpdateCheckpointAsync();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing event");
            }
        }

        private async Task ProcessStreamingEvent(StreamingEvent streamingEvent)
        {
            // Apply business logic
            var processedEvent = new ProcessedEvent
            {
                Id = streamingEvent.Id,
                Timestamp = streamingEvent.Timestamp,
                Value = streamingEvent.Value,
                ProcessedAt = DateTime.UtcNow,
                Category = DetermineCategory(streamingEvent.Value),
                IsAnomaly = DetectAnomaly(streamingEvent.Value)
            };

            // Store in Cosmos DB
            await StoreInCosmosDb(processedEvent);
            
            // Send to downstream systems
            await SendToDownstream(processedEvent);
        }

        private string DetermineCategory(double value)
        {
            return value switch
            {
                < 10 => "Low",
                >= 10 and < 50 => "Medium",
                >= 50 => "High",
                _ => "Unknown"
            };
        }

        private bool DetectAnomaly(double value)
        {
            // Simple anomaly detection logic
            return value > 100 || value < -10;
        }

        private async Task StoreInCosmosDb(ProcessedEvent processedEvent)
        {
            // Implementation for Cosmos DB storage
            _logger.LogInformation($"Storing event {processedEvent.Id} in Cosmos DB");
        }

        private async Task SendToDownstream(ProcessedEvent processedEvent)
        {
            // Send to downstream systems (Power BI, alerts, etc.)
            _logger.LogInformation($"Sending event {processedEvent.Id} to downstream systems");
        }

        private Task ProcessErrorHandler(ProcessErrorEventArgs eventArgs)
        {
            _logger.LogError(eventArgs.Exception, "Error in event processing");
            return Task.CompletedTask;
        }

        public async Task StopProcessingAsync()
        {
            await _processor.StopProcessingAsync();
            _logger.LogInformation("Event processor stopped");
        }
    }

    public class StreamingEvent
    {
        public string Id { get; set; }
        public DateTime Timestamp { get; set; }
        public double Value { get; set; }
        public string Source { get; set; }
    }

    public class ProcessedEvent
    {
        public string Id { get; set; }
        public DateTime Timestamp { get; set; }
        public double Value { get; set; }
        public DateTime ProcessedAt { get; set; }
        public string Category { get; set; }
        public bool IsAnomaly { get; set; }
    }
}