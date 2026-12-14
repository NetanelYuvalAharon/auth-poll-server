import mongoose from 'mongoose';

export const POLL_LIMITS = {
  questionMax: 255,
  optionMax: 100,
  minOptions: 2,
  maxOptions: 4,
  minDurationMinutes: 1,
  maxDurationMinutes: 60,
};

export const POLL_STATUS = ['open', 'ended', 'terminated'];

/** open | ended | terminated for a poll document or plain (lean) object. */
export function pollStatus(poll, now = new Date()) {
  if (poll.status === 'terminated') return 'terminated';
  return now >= poll.endsAt ? 'ended' : 'open';
}

/** Vote counts -> { totalVotes, options: [{ id, text, votes, percentage }] }. */
export function summarizeOptions(options) {
  const totalVotes = options.reduce((sum, o) => sum + o.votes, 0);
  return {
    totalVotes,
    options: options.map((o) => ({
      id: String(o._id ?? o.id), // Mongo option (_id) or live option from Redis (id)
      text: o.text,
      votes: o.votes,
      // Share of all votes on this poll, rounded to one decimal place.
      percentage: totalVotes ? Math.round((o.votes / totalVotes) * 1000) / 10 : 0,
    })),
  };
}

const optionSchema = new mongoose.Schema({
  text: { type: String, required: true, trim: true, maxlength: POLL_LIMITS.optionMax },
  votes: { type: Number, default: 0, min: 0 },
});

const pollSchema = new mongoose.Schema(
  {
    question: { type: String, required: true, trim: true, maxlength: POLL_LIMITS.questionMax },
    options: {
      type: [optionSchema],
      validate: {
        validator: (opts) =>
          opts.length >= POLL_LIMITS.minOptions && opts.length <= POLL_LIMITS.maxOptions,
        message: `A poll needs ${POLL_LIMITS.minOptions}-${POLL_LIMITS.maxOptions} options`,
      },
    },
    durationMinutes: {
      type: Number,
      required: true,
      min: POLL_LIMITS.minDurationMinutes,
      max: POLL_LIMITS.maxDurationMinutes,
      validate: { validator: Number.isInteger, message: 'Duration must be whole minutes' },
      immutable: true,
    },
    // Set by the server when the poll is created; the duration is counted from here.
    createdAt: { type: Date, default: Date.now, immutable: true },
    // Always createdAt + durationMinutes (see the pre-validate hook). Stored so
    // "is it still open?" can be checked inside atomic Mongo updates.
    endsAt: { type: Date, immutable: true },
    // Stored status only changes to "terminated" on purpose. "ended" is derived
    // from endsAt when the poll is read, so no background job is needed.
    status: { type: String, enum: POLL_STATUS, default: 'open' },
    terminatedAt: { type: Date },
    // Increases on every change to the results (vote, terminate). Used as the
    // ETag of GET /polls/:id/results so unchanged results cost a 304 only.
    version: { type: Number, default: 0 },
    createdBy: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true, index: true },
  },
  {
    timestamps: true,
    toJSON: {
      transform(doc, ret) {
        const { totalVotes, options } = summarizeOptions(ret.options);

        ret.id = ret._id.toString();
        ret.status = doc.currentStatus();
        ret.version = ret.version ?? 0;
        ret.totalVotes = totalVotes;
        ret.options = options;

        // createdBy is an ObjectId, a populated user, or null (user deleted).
        const creator = doc.createdBy;
        if (creator instanceof mongoose.Types.ObjectId) {
          ret.createdBy = { id: creator.toString() };
        } else if (creator) {
          ret.createdBy = { id: creator.id, nickname: creator.nickname };
        } else {
          ret.createdBy = null;
        }

        delete ret._id;
        delete ret.__v;
        return ret;
      },
    },
  },
);

pollSchema.index({ createdAt: -1 });

// The deadline is derived from the creation date, never taken from input.
pollSchema.pre('validate', function setDeadline() {
  if (!this.isNew) return;
  if (!this.createdAt) this.createdAt = new Date();
  this.endsAt = new Date(this.createdAt.getTime() + this.durationMinutes * 60_000);
});

/** Mongo filter matching this poll only while it is still open (for atomic updates). */
pollSchema.statics.openFilter = function openFilter(id, now = new Date()) {
  return { _id: id, status: 'open', endsAt: { $gt: now } };
};

/** open | ended | terminated, as of now. */
pollSchema.methods.currentStatus = function currentStatus(now = new Date()) {
  return pollStatus(this, now);
};

export const Poll = mongoose.model('Poll', pollSchema);
