export const initialUpdateNotice = Object.freeze({
  offer: null, dismissedVersion: null, manual: false, phase: 'available', progress: null,
});

/** Tracks offers and user actions without depending on Tauri or the DOM. */
export function updateNotice(state, action) {
  switch (action.type) {
    case 'offer': {
      const sameVersion = state.offer?.version === action.offer?.version;
      if (sameVersion && !action.manual) return state;
      return {
        ...initialUpdateNotice,
        offer: action.offer,
        dismissedVersion: action.manual ? null : state.dismissedVersion,
        manual: !!action.manual,
      };
    }
    case 'later':
      return { ...state, dismissedVersion: state.offer?.version, phase: 'available' };
    case 'install':
      return { ...state, phase: 'installing', progress: null };
    case 'progress':
      return state.phase === 'installing' ? { ...state, progress: action.progress } : state;
    case 'confirm':
    case 'retry':
      return { ...state, phase: action.type === 'confirm' ? 'confirm' : 'available', progress: null };
    default:
      return state;
  }
}

export function visibleUpdate(state) {
  return state.offer && state.offer.version !== state.dismissedVersion ? state.offer : null;
}
