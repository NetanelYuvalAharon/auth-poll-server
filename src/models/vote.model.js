import mongoose from 'mongoose';

/**
 * One document per (poll, user). The unique index is what guarantees a user
 * can vote only once per poll, even if two vote requests arrive at the same time.
 */
const voteSchema = new mongoose.Schema(
  {
    poll: { type: mongoose.Schema.Types.ObjectId, ref: 'Poll', required: true },
    user: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true },
    option: { type: mongoose.Schema.Types.ObjectId, required: true },
  },
  { timestamps: { createdAt: true, updatedAt: false } },
);

voteSchema.index({ poll: 1, user: 1 }, { unique: true });
voteSchema.index({ user: 1 });

export const Vote = mongoose.model('Vote', voteSchema);
