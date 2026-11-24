require "dotenv"
require_relative "lib/dont_forget/rack_app"
require_relative "lib/dont_forget/consumer"

Dotenv.load(File.expand_path(".env", __dir__))

# The consumer runs in the background of the server. Brokers and the registry come from the environment.
Thread.new do
  DontForget::Consumer.new(
    brokers: ENV.fetch("KAFKA_BROKERS").split(","),
    registry_url: ENV.fetch("SCHEMA_REGISTRY_URL"),
    emailer_base_url: ENV.fetch("EMAILER_BASE_URL"),
  ).run
end

run DontForget::RackApp.new
