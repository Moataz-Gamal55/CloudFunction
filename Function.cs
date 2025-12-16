using System;
using System.Net.Http;
using Google.Cloud.Functions.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Options;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace PostmanAuthFunction
{
    public class Function(
        HttpClient httpClient,
        IProducer<Null, string> kafkaProducer,
        IOptions<ClientSettings> clientOptions)
        : IHttpFunction
    {
        private readonly ClientSettings _clientSettings = clientOptions.Value;

        // Dependencies are injected automatically based on Startup.cs

        public async Task HandleAsync(HttpContext context)
        {
            var logger = context.RequestServices.GetService(typeof(ILogger<Function>)) as ILogger;

            // 1. Prepare API Call with Basic Auth
            var request = new HttpRequestMessage(HttpMethod.Get, _clientSettings.ApiUrl);
            var authString = Convert.ToBase64String(Encoding.ASCII.GetBytes($"{_clientSettings.Username}:{_clientSettings.Password}"));
            request.Headers.Authorization = new AuthenticationHeaderValue("Basic", authString);

            // 2. Call External API
            logger?.LogInformation($"Fetching data for client: {_clientSettings.ClientId}...");
            var response = await httpClient.SendAsync(request);
            
            if (!response.IsSuccessStatusCode)
            {
                await context.Response.WriteAsync($"Error fetching data: {response.StatusCode}");
                return;
            }

            var apiData = await response.Content.ReadAsStringAsync();

            // 3. Wrap data with metadata
            var kafkaPayload = new
            {
                ClientId = _clientSettings.ClientId,
                Timestamp = DateTime.UtcNow,
                RawData = JsonSerializer.Deserialize<object>(apiData) // Deserializing to object just to re-serialize neatly
            };

            var messageString = JsonSerializer.Serialize(kafkaPayload);

            // 4. Publish to Kafka
            logger?.LogInformation($"Publishing to Kafka topic: {_clientSettings.KafkaTopic}...");
            
            try 
            {
                var deliveryResult = await kafkaProducer.ProduceAsync(_clientSettings.KafkaTopic, new Message<Null, string> { Value = messageString });
                
                logger?.LogInformation($"Delivered to: {deliveryResult.TopicPartitionOffset}");
                await context.Response.WriteAsync($"Success! Data written to offset {deliveryResult.Offset}");
            }
            catch (ProduceException<Null, string> e)
            {
                logger?.LogError($"Kafka delivery failed: {e.Error.Reason}");
                context.Response.StatusCode = 500;
                await context.Response.WriteAsync($"Kafka Error: {e.Error.Reason}");
            }
        }
    }
}