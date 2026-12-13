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

  # ~1.1 km between consecutive points, so no run is treated as stationary.
  def seed_points(count)
    rows = Array.new(count) do |index|
      {
        user_id: user.id,
        timestamp: base_time.to_i + (index * interval_seconds),
        lonlat: format('POINT(%.6f %.6f)', 13.0 + (index * 0.01), 52.0 + (index * 0.01)),
        tracker_id: 'profile-bench',
        created_at: Time.current,
        updated_at: Time.current
      }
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
    seeded = seed_points(days * 24 * 3600 / interval_seconds)
    delta = PeakMemory.measure { generate_tracks! }
    tracks = user.tracks.count

    puts format('[bench] generation: %<days>d days, %<points>d points -> %<tracks>d tracks, peak +%<mb>.1f MB',
                days: days, points: seeded, tracks: tracks, mb: PeakMemory.mb(delta))

    # A run that produced no tracks measured nothing; fail loudly rather than
    # reporting a number that means nothing.
    expect(tracks).to be > 0
    expect(delta).to be > 0
  end

  it 'reports peak RSS for the boundary merge step' do
    seed_points(days * 24 * 3600 / interval_seconds)
    generate_tracks!
    tracks = user.tracks.count

    delta = PeakMemory.measure do
      Tracks::BoundaryDetector.new(user).resolve_cross_chunk_tracks
    end

    puts format('[bench] boundary merge: over %<tracks>d tracks, peak +%<mb>.1f MB',
                tracks: tracks, mb: PeakMemory.mb(delta))
    expect(tracks).to be > 0
  end
end
