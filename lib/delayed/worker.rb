# frozen_string_literal: true

module Delayed
  class TimeoutError < RuntimeError; end

  # Use Exception so that user code that rescues regular errors won't accidentally catch this
  # rubocop:disable Lint/InheritException
  class CancelledError < Exception; end
  # rubocop:enable Lint/InheritException

  # Raised in a worker's main thread when it receives SIGTERM or SIGINT.
  # It's a SystemExit so that it will still terminate the process if it
  # isn't rescued, and user code that rescues StandardError won't swallow it.
  class ShutdownInterrupt < SystemExit
    def initialize(message = "worker is shutting down")
      super(false, message)
    end
  end

  class RetriableError < RuntimeError
    # this error is a special case.  You _should_ raise
    # it from inside the rescue block for another error,
    # because it indicates: "something made this job fail
    # but we're pretty sure it's transient and it's safe to try again".
    # the workflow is still the same (retry will happen unless
    # retries are exhausted), but it won't call the :error
    # callback unless it can't retry anymore.  It WILL call the
    # separate ":retry" callback, which is ONLY activated
    # for this kind of error.
  end

  require "benchmark"
  require "tmpdir"

  class Worker
    include Delayed::Logging

    SIGNALS = %i[INT TERM QUIT USR1].freeze

    attr_reader :config, :queue_name, :min_priority, :max_priority, :work_queue

    class << self
      # Callback to fire when a delayed job fails max_attempts times. If this
      # callback is defined, then the value of destroy_failed_jobs is ignored, and
      # the job is destroyed if this block returns true.
      #
      # This allows for destroying "uninteresting" failures, while keeping around
      # interesting failures to be investigated later.
      #
      # The block is called with args(job, last_exception)
      attr_accessor :on_max_failures
    end

    cattr_accessor :plugins
    self.plugins = Set.new

    def self.lifecycle
      @lifecycle ||= Delayed::Lifecycle.new
    end

    def self.current_job
      Thread.current[:running_delayed_job]
    end

    def self.running_job(job)
      Thread.current[:running_delayed_job] = job
      yield
    ensure
      Thread.current[:running_delayed_job] = nil
    end

    def initialize(options = {})
      @exit = false
      @parent_pid = options[:parent_pid]
      @queue_name = options[:queue] ||= Settings.queue
      @min_priority = options[:min_priority]
      @max_priority = options[:max_priority]
      @max_job_count = options[:worker_max_job_count].to_i
      @max_memory_usage = options[:worker_max_memory_usage].to_i
      @memory_high_water = options[:worker_memory_high_water]&.to_i || (@max_memory_usage / 2)
      @work_queue = options.delete(:work_queue) || WorkQueue::InProcess.new
      @health_check_type = Settings.worker_health_check_type
      @health_check_config = Settings.worker_health_check_config
      @config = options
      @job_count = 0
      @active_job_mutex = Mutex.new

      @signal_queue = []

      plugins.each(&:inject!)
    end

    def name
      @name ||= "#{Socket.gethostname rescue "X"}:#{id}"
    end

    def process_name=(new_name)
      $0 = "delayed:#{new_name}"
    end

    def exit?
      !!@exit || parent_exited?
    end

    def parent_exited?
      @parent_pid && @parent_pid != Process.ppid
    end

    def wake_up
      @self_pipe[1].write_nonblock(".", exception: false)
      work_queue.wake_up
    end

    def start
      logger.info "Starting worker"
      begin
        Process.setrlimit(:DATA, @max_memory_usage, @max_memory_usage * 2) if @max_memory_usage.positive?
      rescue Errno::EINVAL
        # couldn't set an OS-level limit
      end
      self.process_name =
        "start:#{Settings.worker_procname_prefix}#{@queue_name}:#{min_priority || 0}:#{max_priority || "max"}"
      @self_pipe = IO.pipe
      work_queue.init

      work_thread = Thread.current
      SIGNALS.each do |sig|
        trap(sig) do
          @signal_queue << sig
          wake_up
        end
      end

      raise "Could not register health_check" unless health_check.start

      signal_processor = Thread.new do
        loop do
          @self_pipe[0].read(1)
          case @signal_queue.pop
          when :INT, :TERM
            @exit = true # get the main thread to bail early if it's waiting for a job
            # Force the main thread to bail out of the current job
            work_thread.raise(ShutdownInterrupt)
            # we're going to get SIGKILL'd in a moment, so clean up asap. but leave
            # the active job alone; the main thread is responsible for re-enqueuing or
            # rescheduling it, and unlocking it here would let another worker grab it
            # while that's happening
            cleanup!(except: active_job_ids)
            break
          when :QUIT
            @exit = true
          when :USR1
            # Use the explicit check in case the job changed since the signal was sent
            # Use dedicated thread to avoid blocking the signal handler while making DB queries
            Thread.new { cancel_active_job_if_cancelled(work_thread) }
          else
            logger.error "Unknown signal '#{sig}' received"
          end
        end
      end

      if work_queue.is_a?(WorkQueue::InProcess)
        cancellation_checker = Thread.new do
          loop do
            sleep(Settings.cancellation_check_interval)
            cancel_active_job_if_cancelled(work_thread)
          end
        end
      end

      Thread.handle_interrupt(CancelledError => :never) do
        self.class.lifecycle.run_callbacks(:execute, self) do
          run until exit?
        end
      end

      logger.info "Stopping worker"
    rescue => e
      Rails.logger.fatal("Child process died: #{e.inspect}") rescue nil
      self.class.lifecycle.run_callbacks(:exceptional_exit, self, e) { nil }
    ensure
      cleanup!

      if signal_processor
        signal_processor.kill
        signal_processor.join
      end

      if cancellation_checker
        cancellation_checker.kill
        cancellation_checker.join
      end

      @self_pipe&.each(&:close)
      @self_pipe = nil
    end

    # A partial cleanup (with +except+) happens while the main thread is still
    # handling the active job, so it leaves that job locked and keeps the health
    # check registered; otherwise another process could see the worker as dead
    # and reschedule the job out from under us. The final cleanup does the rest.
    def cleanup!(except: nil)
      unless cleaned?
        work_queue.close
        @cleaned = true
      end

      if except.blank? && !@health_check_stopped
        health_check.stop
        @health_check_stopped = true
      end

      # always clear locks; an earlier partial cleanup may have skipped the active job
      Delayed::Job.clear_locks!(name, except:)
    end

    # the running root job, plus the batch sub-job it's currently running, if any
    def active_job_ids
      @active_job_mutex.synchronize { [@active_root_job&.id, @active_batch_job&.id].compact }
    end

    def cleaned?
      @cleaned
    end

    def run
      return if exit?

      self.class.lifecycle.run_callbacks(:loop, self) do
        self.process_name =
          "pop:#{Settings.worker_procname_prefix}#{@queue_name}:#{min_priority || 0}:#{max_priority || "max"}"
        job = self.class.lifecycle.run_callbacks(:pop, self) do
          work_queue.get_and_lock_next_available(name, config)
        end

        if job
          @active_job_mutex.synchronize { @active_root_job = job }
          configure_for_job(job) do
            @job_count += perform(job)
            @active_job_mutex.synchronize { @active_root_job = nil }
            discard_pending_cancellation

            if @max_job_count.positive? && @job_count >= @max_job_count
              logger.debug "Max job count of #{@max_job_count} exceeded, dying"
              @exit = true
            end

            if @memory_high_water.positive?
              memory = sample_memory
              if memory > @memory_high_water
                logger.debug "Memory usage of #{memory} exceeds high water of #{@memory_high_water}, dying"
                @exit = true
              else
                logger.debug "Memory usage: #{memory}"
              end
            end
          end
        else
          self.process_name =
            "wait:#{Settings.worker_procname_prefix}#{@queue_name}:#{min_priority || 0}:#{max_priority || "max"}"
          sleep(Settings.sleep_delay + (rand * Settings.sleep_delay_stagger)) unless exit?
        end
      end
    end

    def perform(job, in_batch: false)
      begin
        count = 1
        raise Delayed::Backend::JobExpired, "job expired at #{job.expires_at}" if job.expired?
        raise CancelledError, "job #{job.id} cancelled at #{job.cancelled_at}" if job.cancelled?

        self.class.lifecycle.run_callbacks(:perform, self, job) do
          self.process_name = "run:#{Settings.worker_procname_prefix}#{job.id}:#{job.name}"
          logger.info("Processing #{log_job(job, :long)}")
          runtime = Benchmark.realtime do
            # cancellation is only delivered while the job's own code is running, so it can't
            # interrupt our bookkeeping (destroying the job, or failing it in a rescue below)
            Thread.handle_interrupt(CancelledError => :immediate) do
              if job.batch?
                # each job in the batch will have perform called on it, so we don't
                # need a timeout around this
                count = perform_batch(job)
              else
                job.invoke_job
              end
            end
            job.destroy
          end
          logger.info("Completed #{log_job(job, :short)} #{format("%.0fms", runtime * 1000)}")
        end
      rescue ::Delayed::RetriableError => e
        can_retry = job.attempts + 1 < job.inferred_max_attempts
        callback_type = can_retry ? :retry : :error
        self.class.lifecycle.run_callbacks(callback_type, self, job, e) do
          handle_failed_job(job, e)
        end
      rescue ShutdownInterrupt => e
        handle_interrupted_job(job, e)
      rescue SystemExit => e
        # There wasn't really a failure here so no callbacks and whatnot needed,
        # still reschedule the job though.
        job.reschedule(e)
      rescue CancelledError => e
        logger.debug "Job #{job.id} was cancelled"
        self.class.lifecycle.run_callbacks(:error, self, job, e) do
          job.last_error = e.message
          # Do not call on_failure, as a cancelled job must not be simply unlocked
          # and thus the behavior switching that method supports must be ignored
          job.permanent_failure(e)
        end
        # cancellation applies to the whole batch, so don't move on to the next job in it
        raise if in_batch
      rescue Exception => e # rubocop:disable Lint/RescueException
        if e.is_a?(NoMemoryError)
          GC.start # try and free up some memory before reporting the error
          logger.debug "Could not allocate memory (max is #{@max_memory_usage}), dying"
          @exit = true
        end
        self.class.lifecycle.run_callbacks(:error, self, job, e) do
          handle_failed_job(job, e)
        end
      end
      count
    end

    def perform_batch(parent_job)
      batch = parent_job.payload_object
      return unless batch.mode == :serial

      batch.jobs.each do |job|
        job.source = parent_job.source
        job.create_and_lock!(name)
        @active_job_mutex.synchronize { @active_batch_job = job }
        configure_for_job(job) do
          # we're inside the batch's :immediate block; mask again so the sub-job's own bookkeeping
          # is protected. a cancellation that arrives during it is raised once this block exits,
          # which cancels the rest of the batch
          Thread.handle_interrupt(CancelledError => :never) do
            perform(job, in_batch: true)
          end
        end
      ensure
        @active_job_mutex.synchronize { @active_batch_job = nil }
      end
      batch.items.size
    end

    def cancel_active_job_if_cancelled(work_thread)
      job = @active_root_job
      return unless job

      # this runs on a background thread; don't hold a connection from the pool between checks
      cancelled_at = Delayed::Job.connection_pool.with_connection do
        Delayed::Job.where(id: job.id).pick(:cancelled_at)
      end
      return unless cancelled_at && cancelled_at <= Delayed::Job.db_time_now

      @active_job_mutex.synchronize do
        return unless @active_root_job.equal?(job)

        logger.debug "Active job #{job.id} has been cancelled"
        work_thread.raise(CancelledError, "job #{job.id} cancelled at #{cancelled_at}")
      end
    rescue => e
      logger.error("Error while checking for job cancellation: #{e.inspect}")
    end

    # A cancellation that arrives after a job finishes is deferred by handle_interrupt,
    # and would otherwise be raised as soon as the next job starts.
    def discard_pending_cancellation
      while Thread.pending_interrupt?(CancelledError)
        begin
          Thread.handle_interrupt(CancelledError => :immediate) { nil }
        rescue CancelledError => e
          logger.debug "Discarding cancellation for a job that already finished: #{e.message}"
        end
      end
    end

    def handle_interrupted_job(job, error)
      if job.interruptible?
        logger.info("Interrupted #{log_job(job, :short)}; re-enqueuing")
        self.class.lifecycle.run_callbacks(:interrupt, self, job, error) do
          job.requeue_for_interruption(name)
        end
      else
        # There wasn't really a failure here so no callbacks and whatnot needed,
        # still reschedule the job though.
        job.reschedule(error)
      end
    end

    def handle_failed_job(job, error)
      job.last_error = "#{error.message}\n#{error.backtrace.join("\n")}"
      logger.error("Failed with #{error.class} [#{error.message}] (#{job.attempts} attempts)")
      job.reschedule(error)
    end

    def id
      Process.pid
    end

    # set up the session context information, so that it gets logged with the job log lines
    # also set up a unique tmpdir, which will get removed at the end of the job.
    def configure_for_job(job)
      previous_tmpdir = ENV.fetch("TMPDIR", nil)

      self.class.running_job(job) do
        dir = Dir.mktmpdir("job-#{job.id}-#{name.gsub(/[^\w.]/, ".")}-")
        begin
          ENV["TMPDIR"] = dir
          yield
        ensure
          FileUtils.remove_entry(dir, true)
        end
      end
    ensure
      ENV["TMPDIR"] = previous_tmpdir
    end

    def health_check
      @health_check ||= HealthCheck.build(
        type: @health_check_type,
        worker_name: name,
        config: @health_check_config
      )
    end

    # `sample` reports KB, not B
    if File.directory?("/proc")
      # linux w/ proc fs
      LINUX_PAGE_SIZE = (size = `getconf PAGESIZE`.to_i
                         size.positive? ? size : 4096)
      def sample_memory
        s = File.read("/proc/#{Process.pid}/statm").to_i rescue 0
        s * LINUX_PAGE_SIZE / 1024
      end
    else
      # generic unix solution
      def sample_memory
        if Rails.env.test?
          0
        else
          # hmm this is actually resident set size, doesn't include swapped-to-disk
          # memory.
          `ps -o rss= -p #{Process.pid}`.to_i
        end
      end
    end
  end
end
