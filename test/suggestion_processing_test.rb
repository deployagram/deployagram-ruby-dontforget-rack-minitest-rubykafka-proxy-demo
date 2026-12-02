require_relative "test_helper"

class SuggestionProcessingTest < DeployagramTest
  SUGGESTION = {
    "email" => "minitest@ruby.com",
    "suggestion" => {
      "name" => "Refactoring",
      "edition" => "1st",
      "format" => "paperback",
      "authors" => ["Fowler Martin", "Beck Kent"],
    },
  }.freeze

  EXPECTED_EMAIL = {
    "email" => "minitest@ruby.com",
    "subject" => "Don't forget to check this out!",
    "body" => "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!",
  }.freeze

  def test_sendsAnEmailForEachSuggestion
    given_a_suggestion_is_on_the_topic
    when_the_application_reads_the_topic

    then_the_email_is_sent_through_the_proxy
  end

  private

  def given_a_suggestion_is_on_the_topic
    SuggestionSupport.publish_suggestion(SUGGESTION)
  end

  # Runs the consumer until the Emailer double has the email, then stops it. Each record is recorded to the
  # Collector once it has been handled.
  def when_the_application_reads_the_topic
    logger = Deployagram::Minitest.environment.logger_client
    consumer = DontForget::Consumer.new(
      brokers: [SuggestionSupport.brokers],
      registry_url: SuggestionSupport.stack.schema_registry_url,
      emailer_base_url: Deployagram::Minitest.environment.proxy.url,
      around_message: lambda do |message, &handle|
        # Recorded before the handler runs, so the Collector shows the read before the Emailer call.
        Deployagram::Kafka.record_consumed(logger, consuming_app: "DontForget", topic: message.topic,
                                           partition: message.partition, offset: message.offset)
        handle.call
      end,
    )
    @consumer_thread = Thread.new { consumer.run }
    @email = SuggestionSupport.double.next_email(timeout: 30)
    consumer.stop
    @consumer_thread.join(10)
  end

  def then_the_email_is_sent_through_the_proxy
    refute_nil @email, "No email reached the Emailer within 30 seconds"
    assert_equal EXPECTED_EMAIL, @email
  end
end
