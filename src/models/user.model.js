import mongoose from 'mongoose';
import bcrypt from 'bcryptjs';

const userSchema = new mongoose.Schema(
  {
    // Login identifier. Stored lower-cased so "Dana" and "dana" are the same user.
    name: { type: String, required: true, unique: true, trim: true, lowercase: true },
    nickname: { type: String, required: true, trim: true },
    // Hashed; never returned by default queries.
    password: { type: String, required: true, select: false },
  },
  {
    timestamps: true,
    toJSON: {
      // Expose the server-generated id as `id` and strip internal fields.
      transform(_doc, ret) {
        ret.id = ret._id.toString();
        delete ret._id;
        delete ret.__v;
        delete ret.password;
        return ret;
      },
    },
  },
);

userSchema.pre('save', async function hashPassword() {
  if (!this.isModified('password')) return;
  this.password = await bcrypt.hash(this.password, 12);
});

userSchema.methods.comparePassword = function comparePassword(candidate) {
  return bcrypt.compare(candidate, this.password);
};

export const User = mongoose.model('User', userSchema);
