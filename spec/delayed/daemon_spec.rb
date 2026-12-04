# frozen_string_literal: true

require "spec_helper"

RSpec.describe Delayed::Daemon do
  subject { described_class.new(pid_folder) }

  let(:pid_folder) { "/test/pid/folder" }
  let(:pid) { 9999 }

  before do
    allow(subject).to receive(:pid).and_return(pid)
  end

  describe "#stop" do
    it "prints status if not running" do
      expect(subject).to receive(:status).with(print: false, pid:).and_return(false)
      expect(subject).to receive(:status).with(no_args)
      expect(Process).not_to receive(:kill)
      subject.stop
    end

    it "prints status if draining" do
      expect(subject).to receive(:status).with(print: false, pid:).and_return(:draining)
      expect(subject).to receive(:status).with(no_args)
      expect(Process).not_to receive(:kill)
      subject.stop
    end

    it "sends QUIT by default" do
      expect(subject).to receive(:status).with(print: false, pid:).and_return(:running)
      expect(subject).to receive(:puts).with(/Stopping pool/)
      expect(Process).to receive(:kill).with("QUIT", pid)
      expect(subject).to receive(:wait).with(false)
      subject.stop
    end
  end

  describe "last ditch log" do
    let(:dir) { Dir.mktmpdir }
    let(:log_path) { File.join(dir, "last_ditch.log") }

    after { FileUtils.rm_rf(dir) }

    it "pipes to a command when the setting starts with a pipe" do
      allow(Delayed::Settings).to receive(:last_ditch_logfile).and_return("| cat > #{log_path}")

      log = subject.send(:last_ditch_log)
      log.puts "boom"
      log.close

      expect(File.read(log_path)).to eq "boom\n"
    end

    it "appends to the file under the app root otherwise" do
      File.write(log_path, "earlier\n")
      allow(Delayed::Settings).to receive(:last_ditch_logfile).and_return("log/last_ditch.log")
      allow(Delayed::Settings).to receive(:expand_rails_path).with("log/last_ditch.log").and_return(log_path)

      log = subject.send(:last_ditch_log)
      log.puts "boom"
      log.close

      expect(File.read(log_path)).to eq "earlier\nboom\n"
    end
  end
end
