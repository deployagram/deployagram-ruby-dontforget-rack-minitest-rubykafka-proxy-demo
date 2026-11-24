require "avro_turf/messaging"
require "kafka"
require "logger"
require_relative "../../lib/dont_forget/consumer"
require_relative "emailer_double"
require_relative "kafka_stack"

# The Kafka stack and the Emailer double for the Don't Forget tests. The stack starts once, the first time a test
# needs it.
module SuggestionSupport
  SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze

  class << self
    attr_reader :stack, :double

    def ensure_started
      return if @stack

      @stack = KafkaStack::Stack.start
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

    # The consumer calls the Emailer at this base URL. EmailerClient adds the path.
    def emailer_base_url
      "http://localhost:#{EmailerDouble::PORT}"
    end

    # Writes a suggestion to the topic, encoded with its Avro schema.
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
