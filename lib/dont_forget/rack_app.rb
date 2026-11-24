module DontForget
  # The Rack application that Don't Forget serves alongside its consumer. GET /health answers 200 while the
  # process is up.
  class RackApp
    def call(env)
      return [404, {}, []] unless env["PATH_INFO"] == "/health" && env["REQUEST_METHOD"] == "GET"

      [200, { "content-type" => "text/plain" }, ["ok"]]
    end
  end
end
