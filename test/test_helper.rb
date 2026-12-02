require "minitest/autorun"
require "dotenv"
require "deployagram/kafka"
require "deployagram/minitest"
require_relative "support/suggestion_support"

Dotenv.load(File.expand_path("../.env", __dir__))

Deployagram::Minitest.install(proxy_config: SuggestionSupport::PROXY_CONFIG,
                              logger_environment: Deployagram::Kafka::COLLECTOR_ENVIRONMENT)
Minitest.after_run { SuggestionSupport.stop }

class DeployagramTest < Minitest::Test
  def setup
    super
    SuggestionSupport.ensure_started
  end
end
