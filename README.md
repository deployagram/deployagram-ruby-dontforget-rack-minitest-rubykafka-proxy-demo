# Don't Forget demo (Rack, Minitest, ruby-kafka)

A Rack application, with a ruby-kafka consumer that reads suggestions from a Kafka topic and emails each one to the
Emailer over HTTP. The Avro messages carry their schema in the Confluent Schema Registry.

## Run the tests

The tests start a Kafka broker and a Schema Registry in Docker, so Docker must be running.

```bash
bundle install
bundle exec rake test
```
