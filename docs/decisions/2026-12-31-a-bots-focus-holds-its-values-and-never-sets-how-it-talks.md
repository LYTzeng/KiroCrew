# A Bot's Focus holds its values and never sets how it talks

Decided by: Joe Guo (maintainer, @iamwhatever)
Date: 2026-12-31
Supersedes: 2026-12-06-a-bots-own-soul-sets-how-it-talks-over-the-reply-style.md (the reply-style switch and the Focus's place below the rules and goals); 2026-12-18-a-bots-soul-is-shown-as-focus.md (in part: the hint and header wording "and how it replies", and the switch it describes)

## Decision

A Bot's Focus is the values it chooses by where its rules leave a choice, and
never how it talks. The switch **Use this in place of the reply style** is
removed: the reply style chosen in Settings applies to every Bot turn. A stored
Focus record that still carries the old `voice` flag is read without it. The
header the model reads says, in few words, that rules say what the Bot may do,
that where they leave a choice it chooses by its Focus, and that safety rules
and the CRITICAL RULES still win. The Focus opens the Bot's member section,
ahead of its identity, rules and goals.

Each Bot has one Focus switch in the Focus editor, **Use a focus**, which says
whether any Focus reaches its prompt:

| Switch | Own Focus text | What reaches the prompt |
|---|---|---|
| on | saved | its own text |
| on | none | the default Focus Kiro Crew ships |
| off | either | no Focus |

The switch is stored three ways: on, off, or never set. Never set takes the
shipped default, which is off today; a later change of that default reaches only
Bots whose switch was never set, so an owner's explicit off (or on) survives it.
A Bot that already had a saved Focus before the switch existed reads as on, so
nothing changes for it. New Bots and Bots with no saved Focus start unset, so
off.

The switch does not touch the folder's `SOUL.md`: as before, a Bot with Focus
text of its own leaves it out and every other Bot reads it, including a Bot that
follows the default Focus.

The no-persona naming of `2026-12-18-a-bots-soul-is-shown-as-focus.md` stands:
the section is called Focus, the model reads `[YOUR FOCUS]`, and nothing frames
the Bot as a person. Its stored names (`member-soul` records, the `soul` field,
`GET/PUT /api/members/{slug}/soul`) stay.

## Why

- The reply-style switch is purely redundant: a Focus that holds values has
  nothing to say about voice, and the reply style already sets how a Bot talks.
- Rules say what a Bot may do; the Focus only matters where they leave a choice,
  so it reads first and the header keeps the rules above it.
- The default Focus ships with the switch off when unset, for safety; the owner
  may flip that default later, and every user must still be able to turn the
  Focus off for a Bot after such a flip.
- `SOUL.md` handling stays as it was for backward compatibility.

## Evidence

- https://github.com/kirodotdev/KiroCrew/issues/63466 -- the issue, opened from
  the maintainer's account, stating each decision above.
