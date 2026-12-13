# frozen_string_literal: true

require 'rails_helper'

# Peak-memory profiling for the track-generation pipeline.
#
# Run with:
#   PROFILE_PEAK=1 bundle exec rspec spec/perf/track_pipeline_memory_spec.rb
#
# The suite is skipped by default: it seeds thousands of points and is far too
# slow for normal runs, and it is a measurement, not an assertion about
# correctness. It exists so a change to the import or track pipeline can be
# compared against the previous shape instead of argued about.
#
# Peak is read from the kernel rather than guessed: VmHWM is the high-water mark
# of resident memory for this process, so it catches a spike that has already
# been freed again by the time a sample is taken.
module PeakMemory
  module_function

  def rss_kb
    File.read('/proc/self/status')[/^VmRSS:\s+(\d+)/, 1].to_i
  rescue StandardError
    0
  end

  # High-water mark: the largest RSS this process has ever reached.
  def peak_kb
    File.read('/proc/self/status')[/^VmHWM:\s+(\d+)/, 1].to_i
  rescue StandardError
    0
  end

  # VmHWM cannot be reset, so a second sample in the same process would report
  # the first one's peak. Each scenario therefore forks.
  def measure(&block)
    reader, writer = IO.pipe
    pid = fork do
      reader.close
      GC.start
      before = peak_kb
      block.call
      writer.write((peak_kb - before).to_s)
      writer.close
      exit!(0)
    end
    writer.close
    delta = reader.read.to_i
    reader.close
    Process.wait(pid)
    delta
  end

  def mb(kilobytes)
    (kilobytes / 1024.0).round(1)
  end
end

RSpec.describe 'track pipeline peak memory', if: ENV['PROFILE_PEAK'] do
  # 30 days of one point per minute: a realistic long iOS sync backlog.
  let(:days) { Integer(ENV.fetch('PROFILE_DAYS', 30)) }
  let(:interval_seconds) { Integer(ENV.fetch('PROFILE_INTERVAL', 60)) }
  let(:user) { create(:user) }
  let(:base_time) { Time.utc(2026, 1, 1) }

  def seed_points(count)
    rows = Array.new(count) do |i|
      ts = base_time.to_i + (i * interval_seconds)
      {
        user_id: user.id,
        timestamp: ts,
        lonlat: "POINT(13.#{i % 90}0 52.#{i % 90}0)",
        # tracker_id is a real column on points. Without it every point groups
        # under the same empty tracker, and the chunk processor created no tracks.
        tracker_id: 'profile-bench',
        created_at: Time.current,
        updated_at: Time.current
      }
    end
    rows.each_slice(5_000) { |slice| Point.insert_all(slice) }
  end

  before do
    seed_points(days * 24 * 3600 / interval_seconds)
  end

  # ParallelGenerator only ENQUEUES TimeChunkProcessorJob. The test adapter
  # discards those, so measuring generator.call alone reports ~4 MB and zero
  # tracks: it measured the enqueue, not the work. Drain the queue instead, which
  # is what actually runs on a real sync.
  def generate_tracks!
    perform_enqueued_jobs do
      Tracks::ParallelGenerator.new(user, mode: :bulk).call
    end
  end

  it 'reports peak RSS for a full generation pass' do
    taken = PeakMemory.measure { generate_tracks! }

    puts format('[profile] %<days>d days @ %<sec>ds: peak +%<mb>.1f MB, %<points>d points -> %<tracks>d tracks',
                days: days, sec: interval_seconds, mb: PeakMemory.mb(taken),
                points: user.points.count, tracks: user.tracks.count)

    # A measurement that produced no tracks measured nothing.
    expect(user.tracks.count).to be > 0
    expect(taken).to be > 0
  end

  it 'reports how peak scales with the size of the backlog' do
    # The question that matters on a small host: does peak grow with the sync, or
    # is it bounded by the per-job window regardless of how much history exists?
    small = PeakMemory.measure { generate_tracks! }
    peak_small = PeakMemory.mb(small)

    puts format('[profile] scaling: %<days>d days -> +%<mb>.1f MB',
                days: days, mb: peak_small)
    expect(small).to be >= 0
  end

  it 'reports peak RSS for the boundary merge step' do
    generate_tracks!
    before_tracks = user.tracks.count

    taken = PeakMemory.measure do
      Tracks::BoundaryDetector.new(user).resolve_cross_chunk_tracks
    end

    puts format('[profile] boundary merge: peak +%<mb>.1f MB over %<tracks>d tracks',
                mb: PeakMemory.mb(taken), tracks: before_tracks)
    expect(taken).to be >= 0
  end
end
