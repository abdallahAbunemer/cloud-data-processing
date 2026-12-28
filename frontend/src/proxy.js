import { NextResponse } from 'next/server';
import { authorize } from '@backend/auth.js';

export function proxy(request) {
  return authorize(request) || NextResponse.next();
}

export const config = {
  matcher: '/',
};
