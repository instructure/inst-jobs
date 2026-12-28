# frozen_string_literal: true

require "spec_helper"

RSpec.describe Delayed::Pool do
  subject { described_class.new({ workers: [] }) }

  describe "#signal_all_children" do
    it "drops a worker whose process is already gone and still signals the others" do
      gone_pid = 9998
      running_pid = 9999
      subject.workers[gone_pid] = :periodic_audit
      subject.workers[running_pid] = :periodic_audit

      expect(Process).to receive(:kill).with(:QUIT, gone_pid).and_raise(Errno::ESRCH)
      expect(Process).to receive(:kill).with(:QUIT, running_pid)

      subject.send(:signal_all_children, :QUIT)

      expect(subject.workers.keys).to eq [running_pid]
    end
  end
end
