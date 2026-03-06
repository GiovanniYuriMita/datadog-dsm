using Datadog.Trace;
using IBM.XMS;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<ConsumerWorker>();

var host = builder.Build();
host.Run();

public sealed class ConsumerWorker(ILogger<ConsumerWorker> logger) : BackgroundService
{
    private const string QueueName = "DEV.QUEUE.1";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var connectionFactory = BuildConnectionFactory();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var connection = connectionFactory.CreateConnection();
                using var session = connection.CreateSession(false, AcknowledgeMode.AutoAcknowledge);
                using var destination = session.CreateQueue($"queue:///{QueueName}");
                using var consumer = session.CreateConsumer(destination);

                connection.Start();

                while (!stoppingToken.IsCancellationRequested)
                {
                    var received = consumer.Receive(5000);
                    if (received is null)
                    {
                        continue;
                    }

                    if (received is not ITextMessage textMessage)
                    {
                        logger.LogWarning("Message received with unsupported type {Type}", received.GetType().Name);
                        continue;
                    }

                    using var scope = Tracer.Instance.StartActive("mq.consume");
                    scope.Span.Type = "custom";
                    scope.Span.ResourceName = QueueName;
                    scope.Span.SetTag("messaging.system", "ibm_mq");
                    scope.Span.SetTag("messaging.destination", QueueName);
                    scope.Span.SetTag("messaging.operation", "process");
                    scope.Span.SetTag("messaging.destination_kind", "queue");
                    scope.Span.SetTag("span.kind", "consumer");

                    var body = textMessage.Text;
                    logger.LogInformation("Message received: {Body}", body);

                    var delayMs = Random.Shared.Next(200, 1200);
                    Thread.Sleep(delayMs);
                    scope.Span.SetTag("processing.delay_ms", delayMs.ToString());
                }
            }
            catch (XMSException ex)
            {
                logger.LogError(ex, "MQ consumer failed with XMS error. Retrying in 5s.");
                logger.LogError("MQ consumer details: message={Message}; errorCode={ErrorCode}; linked={Linked}",
                    ex.Message,
                    ex.ErrorCode,
                    ex.LinkedException?.Message ?? "none");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Unexpected consumer error. Retrying in 5s.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private static IConnectionFactory BuildConnectionFactory()
    {
        var factoryFactory = XMSFactoryFactory.GetInstance(XMSC.CT_WMQ);
        var connectionFactory = factoryFactory.CreateConnectionFactory();

        connectionFactory.SetStringProperty(XMSC.WMQ_HOST_NAME, Environment.GetEnvironmentVariable("MQ_HOST") ?? "localhost");
        connectionFactory.SetIntProperty(XMSC.WMQ_PORT, int.Parse(Environment.GetEnvironmentVariable("MQ_PORT") ?? "1414"));
        connectionFactory.SetStringProperty(XMSC.WMQ_CHANNEL, Environment.GetEnvironmentVariable("MQ_CHANNEL") ?? "DEV.APP.SVRCONN");
        connectionFactory.SetStringProperty(XMSC.WMQ_QUEUE_MANAGER, Environment.GetEnvironmentVariable("MQ_QUEUE_MANAGER") ?? "QM1");
        connectionFactory.SetIntProperty(XMSC.WMQ_CONNECTION_MODE, XMSC.WMQ_CM_CLIENT);
        connectionFactory.SetIntProperty(XMSC.WMQ_CLIENT_RECONNECT_OPTIONS, XMSC.WMQ_CLIENT_RECONNECT);
        connectionFactory.SetIntProperty(XMSC.WMQ_CLIENT_RECONNECT_TIMEOUT, 60);
        connectionFactory.SetStringProperty(XMSC.USERID, Environment.GetEnvironmentVariable("MQ_APP_USER") ?? "app");
        connectionFactory.SetStringProperty(XMSC.PASSWORD, Environment.GetEnvironmentVariable("MQ_APP_PASSWORD") ?? "passw0rd");

        return connectionFactory;
    }

}
