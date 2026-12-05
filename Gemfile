# frozen_string_literal: true

source "https://rubygems.org"

plugin "bundler-multilock", "~> 2.0"
return unless Plugin.loaded?("bundler-multilock")

gemspec

lockfile "Gemfile.activerecord-7.1.lock" do
  gem "activerecord", "~> 7.1.0"
  gem "activerecord-pg-extensions", "~> 0.6.0"
  gem "json", "< 3.0"
  gem "railties", "~> 7.1.0"
end

lockfile "Gemfile.activerecord-7.2.lock" do
  gem "activerecord", "~> 7.2.0"
  gem "activerecord-pg-extensions", "~> 0.8"
  gem "json", "< 3.0"
  gem "railties", "~> 7.2.0"
end

lockfile "Gemfile.activerecord-8.0.lock" do
  gem "activerecord", "~> 8.0.0"
  gem "activerecord-pg-extensions", "~> 0.8"
  gem "json", "< 3.0"
  gem "railties", "~> 8.0.0"
end

lockfile do
  gem "activerecord", "~> 8.1.0"
  gem "activerecord-pg-extensions", "~> 0.8"
  gem "json", "~> 3.2"
  gem "railties", "~> 8.1.0"
end

group :development, :test do
  gem "bump"
  gem "database_cleaner", "~> 2.0"
  gem "database_cleaner-active_record", "~> 2.0"
  gem "debug"
  gem "diplomat", "~> 2.6.3"
  gem "mutex_m"
  gem "ostruct"
  gem "pg"
  gem "rack-test"
  gem "rake"
  gem "rspec", "~> 3.10"
  gem "rubocop-inst", "~> 1"
  gem "rubocop-rails", "~> 2.11"
  gem "rubocop-rake", "~> 0.6"
  gem "rubocop-rspec", "~> 3.0"
  gem "sinatra"
  gem "sinatra-contrib", "~> 4.2"
  gem "timecop", "~> 0.9"
  gem "webmock"
end
