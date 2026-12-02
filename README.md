# Deployagram Ruby Don't Forget demo (Rack, Minitest, ruby-kafka, HTTP Proxy)

Don't Forget reads Avro suggestions from the org-qualified topic, and emails each one to the Emailer with
`POST /Emailer/email`. The consumer uses ruby-kafka and avro_turf, and the app is a Rack app that serves `GET /health`
and runs the consumer in the background (`config.ru`).

The service test starts the Kafka stack and an Emailer double on port 9050. The Proxy forwards the Emailer call to the
double and records it. The consumer's handling of each record is wrapped with `Deployagram::Kafka.record_consumed`
through the `around_message` seam.

## Run

```bash
bundle install
bundle exec ruby -Itest -e 'Dir["test/*_test.rb"].each { |f| require "./#{f}" }'
```

Docker must be running, with `.env` and `.deployagram` in this folder (copied from the Node demo; both are kept out of
git).

## Status

- [x] 1 of 1 test passes through the Proxy. The Collector records the Emailer call and the consumed record under the
  test's marker.
- [ ] Pipeline.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
