require "avro_turf/messaging"
require "kafka"
require "logger"
require "timeout"
require_relative "../../lib/dont_forget/consumer"
require_relative "emailer_double"

# The Kafka stack, the Emailer double, and the Proxy-routed Emailer for the Don't Forget tests.
# It starts once, the first time a test needs it, and the Collector is pointed at the stack's broker and registry.
module SuggestionSupport
  SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze
  # The Proxy settings that route DontForget -> Emailer through the Proxy. The names match the Node demo.
  PROXY_CONFIG = {
    "proxy.namesOfSourceApps.Emailer/email" => "DontForget",
    "proxy.proxiedAppNames.Emailer/email" => "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer",
    "proxy.proxiedApps.Emailer/email" => "http://host.docker.internal:#{EmailerDouble::PORT}/Emailer/email",
  }.freeze

  class << self
    attr_reader :stack, :double

    def ensure_started
      return if @stack

      logger = Deployagram::Minitest.environment.logger_client
      @stack = Deployagram::Kafka::Stack.start_for(logger)
      @double = EmailerDouble.new.start
    end

    def stop
      @double&.stop
      @stack&.stop
      @stack = nil
      @double = nil
    end

    def brokers
      stack.bootstrap_servers
    end

    # Writes a suggestion to the topic, as BookOverflow does, encoded with its Avro schema.
    def publish_suggestion(message)
      encoder = AvroTurf::Messaging.new(registry_url: stack.schema_registry_url, schemas_path: SCHEMAS_PATH,
                                        logger: Logger.new(nil))
      value = encoder.encode(message, schema_name: "DontForgetMessage",
                             namespace: "com.deployagram.demo.quarkus.avro",
                             subject: "#{DontForget::Consumer::TOPIC}-value")
      kafka = Kafka.new(seed_brokers: [brokers], client_id: "suggestion-writer", logger: Logger.new(nil))
      ensure_topic(kafka)
      kafka.deliver_message(value, topic: DontForget::Consumer::TOPIC)
    end

    def ensure_topic(kafka)
      kafka.create_topic(DontForget::Consumer::TOPIC, num_partitions: 1, replication_factor: 1)
    rescue Kafka::TopicAlreadyExists
      nil
    end
  end
end
