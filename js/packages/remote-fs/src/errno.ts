// Linux errno numbers, which RBEP uses whatever the server's OS (spec §6.2).
// Source: https://github.com/torvalds/linux/blob/v6.12/include/uapi/asm-generic/errno-base.h
// and https://github.com/torvalds/linux/blob/v6.12/include/uapi/asm-generic/errno.h
// Reference: errno(3), https://man7.org/linux/man-pages/man3/errno.3.html
export const Errno = {
  EACCES: 13,
  EAGAIN: 11,
  EBADF: 9,
  EBUSY: 16,
  EEXIST: 17,
  EFBIG: 27,
  EINVAL: 22,
  EIO: 5,
  EISDIR: 21,
  ELOOP: 40,
  EMFILE: 24,
  ENAMETOOLONG: 36,
  ENFILE: 23,
  ENOENT: 2,
  ENOSPC: 28,
  ENOSYS: 38,
  ENOTDIR: 20,
  ENOTEMPTY: 39,
  ENXIO: 6,
  EOPNOTSUPP: 95,
  EPERM: 1,
  EPIPE: 32,
  EROFS: 30,
  ESRCH: 3,
  ESTALE: 116,
  EXDEV: 18,
} as const;

export class FsFailure extends Error {
  constructor(
    readonly errno: number,
    message: string,
  ) {
    super(message);
  }
}

const ERRNO_TO_CODE = new Map<number, string>(
  Object.entries(Errno).map(([code, num]) => [num, code]),
);

/** Translates a Linux errno number (RBEP spec §6.2) to its POSIX code string. */
export const errnoCode = (errno: number): string => ERRNO_TO_CODE.get(errno) ?? 'EIO';

/** Translates a Node `fs` error, whose `code` names the host's errno, to Linux's number. */
export const errnoOf = (error: unknown): number => {
  if (error instanceof FsFailure) return error.errno;
  const code = (error as NodeJS.ErrnoException | undefined)?.code;
  switch (code) {
    case 'EMLINK': {
      // NOTICE: FreeBSD and macOS report open(O_NOFOLLOW) on a symlink as
      // EMLINK; Linux reports ELOOP.
      return Errno.ELOOP;
    }
    case 'EWOULDBLOCK': {
      return Errno.EAGAIN;
    }
    case 'EPERM':
    case 'ENOENT':
    case 'ESRCH':
    case 'EIO':
    case 'ENXIO':
    case 'EBADF':
    case 'EAGAIN':
    case 'EACCES':
    case 'EBUSY':
    case 'EEXIST':
    case 'EXDEV':
    case 'ENOTDIR':
    case 'EISDIR':
    case 'EINVAL':
    case 'ENFILE':
    case 'EMFILE':
    case 'EFBIG':
    case 'ENOSPC':
    case 'EROFS':
    case 'EPIPE':
    case 'ENAMETOOLONG':
    case 'ENOSYS':
    case 'ENOTEMPTY':
    case 'ELOOP':
    case 'EOPNOTSUPP':
    case 'ESTALE': {
      return Errno[code];
    }
    case 'ENOTSUP': {
      return Errno.EOPNOTSUPP;
    }
    default: {
      return Errno.EIO;
    }
  }
};
