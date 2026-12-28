# frozen_string_literal: true

require "fileutils"

module Delayed
  # Daemon controls the parent process that runs the Pool and monitors the Worker processes.
  class Daemon
    attr_reader :pid_folder

    def initialize(pid_folder)
      @pid_folder = pid_folder
    end

    def status(print: true, pid: self.pid)
      alive = pid && Delayed::Util.process_running?(pid) && :running
      alive ||= :draining if pid && Delayed::Util.process_running?(-pid)
      if alive
        puts "Delayed jobs #{alive}, pool PID: #{pid}" if print
      elsif print && print != :alive
        puts "No delayed jobs pool running"
      end
      alive
    end

    def daemonize!
      FileUtils.mkdir_p(pid_folder)
      puts "Daemonizing..."

      exit if fork
      Process.setsid
      exit if fork
      Process.setpgrp

      @daemon = true
      lock_file = File.open(pid_file, "wb") # rubocop:disable Style/FileOpen
      # someone else is already running; just exit
      exit unless lock_file.flock(File::LOCK_EX | File::LOCK_NB)
      at_exit { lock_file.flock(File::LOCK_UN) }
      lock_file.puts(Process.pid.to_s)
      lock_file.flush

      # if we blow up so badly that we can't syslog the error, try to send
      # it somewhere useful
      $stdin.reopen(File::NULL)
      $stdout.reopen(last_ditch_log)
      $stderr.reopen($stdout)
      $stdout.sync = $stderr.sync = true
    end

    # stop the currently running daemon (not this current process, the one in the pid_file)
    def stop(kill: false, pid: self.pid)
      alive = status(pid:, print: false)
      if alive == :running || (kill && alive == :draining)
        puts "Stopping pool #{pid}..."
        signal = kill ? "TERM" : "QUIT"
        begin
          Process.kill(signal, pid)
        rescue Errno::ESRCH
          # ignore if the pid no longer exists
        end
        wait(kill)
      else
        status
      end
    end

    def wait(kill)
      if kill
        sleep(0.5) while status(pid:, print: false)
      else
        sleep(0.5) while status(pid:, print: false) == :running
      end
    end

    def pid_file
      File.join(pid_folder, "delayed_jobs_pool.pid")
    end

    def pid
      if File.file?(pid_file)
        pid = File.read(pid_file).to_i
        pid = nil unless pid.positive?
      end
      pid
    end

    def daemonized?
      !!@daemon
    end

    private

    def last_ditch_log
      logfile = Settings.last_ditch_logfile || "log/delayed_job.log"
      if logfile.start_with?("|")
        IO.popen(logfile[1..], "w")
      else
        File.open(Settings.expand_rails_path(logfile), "a")
      end
    end
  end
end
