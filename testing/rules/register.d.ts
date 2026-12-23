// Generated from anatase::features::rules::registry::CATALOG. Do not edit by hand.
interface RuleMeta {
  readonly id: string;
  readonly on: 'message.created' | 'message.edited' | 'member.joined' | 'member.left' | 'reaction.changed' | 'timer.fired';
  readonly priority?: number;
  readonly flow?: 'continue' | 'stop';
  readonly needs: readonly ('state.get'|'state.put'|'stats.count'|'reply'|'interaction'|'review'|'mute')[];
}
interface Message {
  readonly kind: string;
  readonly chat: string;
  readonly user: string | null;
  readonly id: string | null;
  readonly at: number;
  readonly topic: string | null;
  readonly admin: boolean;
  readonly text: string | null;
  readonly replyUser: string | null;
  readonly replyId: string | null;
}
type Member = Message;
interface Reaction extends Message { readonly author: string | null; readonly oldReactions: readonly string[]; readonly newReactions: readonly string[]; }
type Timer = Message;
type Action = ReplyAction | InteractionAction | PutAction | ReviewAction | MuteAction;
declare function register<T extends RuleMeta['on']>(meta: RuleMeta & {on:T}, handler: (e: T extends 'reaction.changed' ? Reaction : Message) => Promise<Action[]>): void;
declare const state: { get(key: string): Promise<unknown> };
declare const text: { fold(value: string): Promise<string> };
declare const stats: { count(seconds: number): Promise<number> };
// reply v1 (action) — send reply message [grant: reply]
type ReplyAction = ['reply', string];
// interaction v1 (action) — record interaction between actor and target [grant: interaction]
type InteractionAction = ['interaction', string, string, string];
// cooldown.start v1 (action) — set cooldown deadline [grant: state.put]
type PutAction = ['put', string, unknown];
// mute v1 (action) — request mute sanction [grant: mute]
type MuteAction = ['mute', string, number];
// review v1 (action) — enqueue message for spam review [grant: review]
type ReviewAction = ['review', string];
