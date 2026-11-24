require "minitest/autorun"
require_relative "support/suggestion_support"

Minitest.after_run { SuggestionSupport.stop }

class SuggestionTest < Minitest::Test
  def setup
    super
    SuggestionSupport.ensure_started
  end
end
