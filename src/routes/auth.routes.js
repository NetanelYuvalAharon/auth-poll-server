import { Router } from 'express';
import jwt from 'jsonwebtoken';
import { config } from '../config.js';
import { User } from '../models/user.model.js';
import { requireAuth } from '../middleware/auth.middleware.js';

export const authRouter = Router();

const signToken = (user) =>
  jwt.sign({ sub: user.id, name: user.name }, config.jwtSecret, {
    expiresIn: config.jwtExpiresIn,
  });

const asTrimmedString = (v) => (typeof v === 'string' ? v.trim() : '');

function validateRegistration({ name, nickname, password }) {
  const errors = {};
  if (name.length < 3 || name.length > 50) errors.name = 'Name must be 3-50 characters';
  if (nickname.length < 2 || nickname.length > 30) errors.nickname = 'Nickname must be 2-30 characters';
  if (password.length < 8 || password.length > 128) errors.password = 'Password must be 8-128 characters';
  return errors;
}

/**
 * POST /api/auth/register
 * body: { name, nickname, password }
 * The server generates the user id.
 */
authRouter.post('/register', async (req, res) => {
  const name = asTrimmedString(req.body?.name);
  const nickname = asTrimmedString(req.body?.nickname);
  const password = typeof req.body?.password === 'string' ? req.body.password : '';

  const errors = validateRegistration({ name, nickname, password });
  if (Object.keys(errors).length) {
    return res.status(400).json({ message: 'Validation failed', errors });
  }

  if (await User.exists({ name: name.toLowerCase() })) {
    return res.status(409).json({ message: 'A user with this name already exists' });
  }

  try {
    const user = await User.create({ name, nickname, password });
    return res.status(201).json({ user: user.toJSON(), token: signToken(user) });
  } catch (err) {
    // Unique index race: two registrations with the same name at once
    if (err?.code === 11000) {
      return res.status(409).json({ message: 'A user with this name already exists' });
    }
    throw err;
  }
});

/**
 * POST /api/auth/login
 * body: { name, password }
 */
authRouter.post('/login', async (req, res) => {
  const name = asTrimmedString(req.body?.name).toLowerCase();
  const password = typeof req.body?.password === 'string' ? req.body.password : '';

  if (!name || !password) {
    return res.status(400).json({ message: 'Name and password are required' });
  }

  const user = await User.findOne({ name }).select('+password');
  // Same message for unknown user and wrong password, so names can't be probed.
  if (!user || !(await user.comparePassword(password))) {
    return res.status(401).json({ message: 'Invalid name or password' });
  }

  return res.json({ user: user.toJSON(), token: signToken(user) });
});

/**
 * GET /api/auth/me   (requires Bearer token)
 */
authRouter.get('/me', requireAuth, async (req, res) => {
  const user = await User.findById(req.userId);
  if (!user) return res.status(404).json({ message: 'User not found' });
  return res.json({ user: user.toJSON() });
});
