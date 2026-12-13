# frozen_string_literal: true

require 'rails_helper'

# Peak-memory benchmark for the track pipeline.
#
# Run with:
#   PROFILE_PEAK=1 RAILS_MAX_THREADS=10 bundle exec rspec spec/perf/track_pipeline_memory_spec.rb
#
# Skipped by default: it seeds tens of thousands of points and is a measurement,
# not a correctness assertion, so it must never slow the normal suite.
#
# Two details make the measurement real:
#
# * `:non_transactional`. Fixtures are committed, because each scenario forks and
#   measures in the child. A forked child inherits its parent's connection but
#   NOT its uncommitted rows, so inside the usual wrapping transaction every
#   query in the child sees an empty table and the benchmark silently measures
#   nothing. The repo already has this tag for its concurrency specs.
#
# * VmHWM, the kernel's high-water mark for this process, instead of sampling
#   RSS. A poll can miss a spike that is already freed; VmHWM cannot. It cannot
#   be reset either, which is why each scenario runs in its own forked child.
module PeakMemory
  module_function

  def rss_kb
    File.read('/proc/self/status')[/^VmRSS:\s+(\d+)/, 1].to_i
  rescue StandardError
    0
  end

  # Largest RSS this process has ever reached.
  def peak_kb
    File.read('/proc/self/status')[/^VmHWM:\s+(\d+)/, 1].to_i
  rescue StandardError
    0
  end

  # Runs the block in a forked child and returns the peak RSS delta in KB.
  # The child reports back over a pipe; exit! skips at_exit hooks so the parent's
  # database cleaner and SimpleCov teardown do not run twice.
  def measure(&block)
    reader, writer = IO.pipe
    pid = fork do
      reader.close
      GC.start
      baseline = peak_kb
      block.call
      writer.write((peak_kb - baseline).to_s)
      writer.close
      exit!(0)
    end
    writer.close
    delta_kb = reader.read.to_i
    reader.close
    Process.wait(pid)
    delta_kb
  end

  def mb(kilobytes)
    (kilobytes / 1024.0).round(1)
  end
end

RSpec.describe 'track pipeline peak memory', :non_transactional, threads: 10, if: ENV['PROFILE_PEAK'] do
  let(:days) { Integer(ENV.fetch('PROFILE_DAYS', 30)) }
  let(:interval_seconds) { Integer(ENV.fetch('PROFILE_INTERVAL', 60)) }
  let(:user) { create(:user) }
  let(:base_time) { Time.utc(2026, 1, 1) }

  # Realistic driving days, not one continuous 30-day stream. A point every
  # `interval_seconds` with no gaps merges into a single track, because the run is
  # never longer than the route gap threshold, so the interesting work (many short
  # tracks that then need merging) never happens.
  #
  # Each day is a driving burst of `minutes_per_day` and then a gap long enough to
  # end the track, which is what a phone actually records.
  def seed_points
    minutes_per_day = Integer(ENV.fetch('PROFILE_MINUTES_PER_DAY', 180))
    per_day = (minutes_per_day * 60) / interval_seconds
    rows = []

    days.times do |day|
      day_start = base_time.to_i + (day * 86_400)
      per_day.times do |index|
        offset = index * interval_seconds
        # ~1.1 km between consecutive points so no stretch is treated as stationary.
        lon = 13.0 + (day * 0.1) + (offset * 0.0001)
        lat = 52.0 + (day * 0.1) + (offset * 0.0001)
        rows << {
          user_id: user.id,
          timestamp: day_start + offset,
          lonlat: format('POINT(%.6f %.6f)', lon, lat),
          tracker_id: 'profile-bench',
          created_at: Time.current,
          updated_at: Time.current
        }
      end
    end

    rows.each_slice(5_000) { |slice| Point.insert_all(slice) }
    rows.size
  end

  # ParallelGenerator only enqueues TimeChunkProcessorJob; the test adapter
  # discards those, so draining the queue is what actually runs the pipeline.
  def generate_tracks!
    perform_enqueued_jobs do
      Tracks::ParallelGenerator.new(user, mode: :bulk).call
    end
  end

  it 'reports peak RSS for a full generation pass' do
    seeded = seed_points
    delta = PeakMemory.measure { generate_tracks! }
    tracks = user.tracks.count

    puts format('[bench] generation: %<days>d days, %<points>d points -> %<tracks>d tracks, peak +%<mb>.1f MB',
                days: days, points: seeded, tracks: tracks, mb: PeakMemory.mb(delta))

    # A run that produced no tracks measured nothing; fail loudly rather than
    # reporting a number that means nothing.
    expect(tracks).to be > 0
    expect(delta).to be > 0
  end

  it 'reports peak RSS and wall time for the boundary merge step' do
    seed_points
    generate_tracks!
    tracks = user.tracks.count

    delta = PeakMemory.measure do
      Tracks::BoundaryDetector.new(user).resolve_cross_chunk_tracks
    end

    elapsed = Benchmark.realtime do
      Tracks::BoundaryDetector.new(user).resolve_cross_chunk_tracks
    end

    puts format('[bench] boundary merge: over %<tracks>d tracks, peak +%<mb>.1f MB, %<ms>.1f ms',
                tracks: tracks, mb: PeakMemory.mb(delta), ms: elapsed * 1000)
    expect(tracks).to be > 0
  end
end
