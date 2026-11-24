require "avro_turf/messaging"
require "kafka"
require "logger"
require_relative "emailer_client"
require_relative "suggestion_email"

module DontForget
  # Reads suggestions from the topic and emails each one to the Emailer. Each message is Avro, with its schema in
  # the Confluent Schema Registry. The application has no instrumentation: the test passes around_message to wrap
  # each message's handling, for example to record it.
  class Consumer
    TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic".freeze
    GROUP_ID = "boot-dont-forget".freeze
    SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze

    def initialize(brokers:, registry_url:, emailer_base_url:, around_message: nil)
      @brokers = brokers
      @registry_url = registry_url
      @emailer = EmailerClient.new(emailer_base_url)
      @around_message = around_message
    end

    # Blocks, reading messages from the beginning of the topic, until stop is called.
    def run
      kafka = Kafka.new(seed_brokers: @brokers, client_id: "dont-forget", logger: Logger.new(nil))
      @consumer = kafka.consumer(group_id: GROUP_ID)
      @consumer.subscribe(TOPIC, start_from_beginning: true)
      @consumer.each_message { |message| handle(message) }
    ensure
      @consumer&.stop
    end

    def stop
      @consumer&.stop
    end

    private

    def handle(message)
      if @around_message
        @around_message.call(message) { process(message) }
      else
        process(message)
      end
    end

    def process(message)
      suggestion = messaging.decode(message.value)
      @emailer.send_email(SuggestionEmail.for(suggestion))
    end

    def messaging
      @messaging ||= AvroTurf::Messaging.new(registry_url: @registry_url, schemas_path: SCHEMAS_PATH,
                                             logger: Logger.new(nil))
    end
  end
end
