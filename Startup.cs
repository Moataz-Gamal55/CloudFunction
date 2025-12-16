using Google.Cloud.Functions.Hosting;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Confluent.Kafka;

[assembly: FunctionsStartup(typeof(PostmanAuthFunction.Startup))]

namespace PostmanAuthFunction
{
    public class Startup : FunctionsStartup
    {
        public override void ConfigureAppConfiguration(WebHostBuilderContext context, IConfigurationBuilder configuration)
        {
            // 1. Load standard appsettings (Infrastructure config)
            configuration.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true);

            // 2. Load the specific client config (Logic config)
            // This allows you to swap this file to change client behavior
            configuration.AddJsonFile("client-config.json", optional: false, reloadOnChange: true);
            
            // 3. Environment variables overwrite appsettings (Crucial for Cloud Run)
            configuration.AddEnvironmentVariables(); 
        }

        public override void ConfigureServices(WebHostBuilderContext context, IServiceCollection services)
        {
            var config = context.Configuration;

            // Bind Configuration Objects
            services.Configure<ClientSettings>(config.GetSection("ClientSettings"));
            services.Configure<KafkaSettings>(config.GetSection("KafkaSettings"));

            // Register HttpClient
            services.AddHttpClient();

            // Register Kafka Producer as a Singleton
            var kafkaConfig = config.GetSection("KafkaSettings").Get<KafkaSettings>();
            var producerConfig = new ProducerConfig { BootstrapServers = kafkaConfig.BootstrapServers };

            services.AddSingleton<IProducer<Null, string>>(sp => 
                new ProducerBuilder<Null, string>(producerConfig).Build());
        }
    }

    // Configuration Models
    public class ClientSettings
    {
        public string ClientId { get; set; }
        public string ApiUrl { get; set; }
        public string Username { get; set; }
        public string Password { get; set; }
        public string KafkaTopic { get; set; }
    }

    public class KafkaSettings
    {
        public string BootstrapServers { get; set; }
    }
}