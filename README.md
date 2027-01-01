# Zerocracy API Ruby Client

[![DevOps By Rultor.com](https://www.rultor.com/b/zerocracy/baza.rb)](https://www.rultor.com/p/zerocracy/baza.rb)

[![rake](https://github.com/zerocracy/baza.rb/actions/workflows/rake.yml/badge.svg)](https://github.com/zerocracy/baza.rb/actions/workflows/rake.yml)
[![PDD status](https://www.0pdd.com/svg?name=zerocracy/baza.rb)](https://www.0pdd.com/p?name=zerocracy/baza.rb)
[![Gem Version](https://badge.fury.io/rb/baza.rb.svg)](https://badge.fury.io/rb/baza.rb)
[![Test Coverage](https://img.shields.io/codecov/c/github/zerocracy/baza.rb.svg)](https://codecov.io/github/zerocracy/baza.rb?branch=master)
[![Yard Docs](https://img.shields.io/badge/yard-docs-blue.svg)](https://rubydoc.info/github/zerocracy/baza.rb/master/frames)
[![Hits-of-Code](https://hitsofcode.com/github/zerocracy/baza.rb)](https://hitsofcode.com/view/github/zerocracy/baza.rb)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](https://github.com/zerocracy/baza.rb/blob/master/LICENSE.txt)
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fzerocracy%2Fbaza.rb.svg?type=shield&issueType=license)](https://app.fossa.com/projects/git%2Bgithub.com%2Fzerocracy%2Fbaza.rb?ref=badge_shield&issueType=license)

It's a client for [Zerocracy API](https://www.zerocracy.com), in Ruby.

## Read the latest job result

Add `gem 'baza.rb'` to your Gemfile and run `bundle install`.
Save the following as `job.rb`, set `ZEROCRACY_TOKEN` in your environment
and pass the job name without its `.fb` extension, for example
`bundle exec ruby job.rb atlas`.

```ruby
require 'baza-rb'

baza = BazaRb.new('api.zerocracy.com', 443, ENV.fetch('ZEROCRACY_TOKEN'))
id = baza.recent(ARGV.fetch(0))
if baza.finished?(id)
  puts "Job ##{id} exited with status #{baza.exit_code(id)}"
  puts baza.stdout(id)
else
  puts "Job ##{id} is still running"
end
```

## How to contribute

Read
[these guidelines](https://www.yegor256.com/2014/04/15/github-guidelines.html).
Make sure your build is green before you contribute
your pull request. You will need to have
[Ruby](https://www.ruby-lang.org/en/) 3.3+ and
[Bundler](https://bundler.io/) installed. Then:

```bash
bundle update
bundle exec rake
```

If it's clean and you don't see any error messages, submit your pull request.
