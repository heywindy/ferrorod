/-! Who reads a setting, and who may be refused for it.

An answer is a program that asks for settings on its way: which one it asks for next may depend on what it heard. `S` are their names, `V` their
values. Spark's answer is `run`. ferrorod knows some settings and all their values (`knows`); of the others it knows only what an answer is with the
usual value. So it asks at the place where a setting is read, and refuses there when the value is another one, with the name of that setting.

Proved: what it gives is what Spark gives; it refuses only for a setting that is read on the way and has another value; and so a setting that
nobody reads on the way refuses nobody. The table of who reads what is in `src/functions/settings.blood`, and `tests/settings.py` asks Spark. -/
namespace Settings
variable {S V A : Type}

inductive Answer (S V A : Type) where
  | done (a : A)
  | read (s : S) (next : V → Answer S V A)

def run (c : S → V) : Answer S V A → A
  | .done a => a
  | .read s next => run c (next (c s))

/-- What is asked for on the way, when the settings are `c`. -/
def reads (c : S → V) : Answer S V A → List S
  | .done _ => []
  | .read s next => s :: reads c (next (c s))

/-- Settings that agree in what is read give the same answer, and read the same. -/
theorem unread_changes_nothing (t : Answer S V A) (c d : S → V) (same : ∀ s ∈ reads c t, c s = d s) :
    run c t = run d t ∧ reads c t = reads d t := by
  induction t with
  | done a => exact ⟨rfl, rfl⟩
  | read s next ih =>
    have here : c s = d s := same s (by simp [reads])
    have rest := ih (c s) (fun x hx => same x (by simp [reads, hx]))
    simp only [run, reads]
    rw [← here]
    exact ⟨rest.1, by rw [rest.2]⟩

variable [DecidableEq V]

/-- What ferrorod does. `.error s`: refused, for this setting. -/
def ours (knows : S → Bool) (usual c : S → V) : Answer S V A → Except S A
  | .done a => .ok a
  | .read s next => if knows s || decide (c s = usual s) then ours knows usual c (next (c s)) else .error s

/-- An answer that is given is the one of Spark. -/
theorem given_is_right (knows : S → Bool) (usual c : S → V) (t : Answer S V A) (a : A) (h : ours knows usual c t = .ok a) : run c t = a := by
  induction t with
  | done b => simpa [ours, run] using h
  | read s next ih =>
    unfold ours at h
    split at h
    · exact ih (c s) h
    · cases h

/-- A refusal names a setting that is read on the way and has another value than the usual one. -/
theorem refused_for_a_reason (knows : S → Bool) (usual c : S → V) (t : Answer S V A) (s : S) (h : ours knows usual c t = .error s) :
    s ∈ reads c t ∧ c s ≠ usual s ∧ knows s = false := by
  induction t with
  | done b => simp [ours] at h
  | read r next ih =>
    unfold ours at h
    split at h
    · have := ih (c r) h
      exact ⟨by simp [reads, this.1], this.2⟩
    · rename_i no
      simp only [Bool.or_eq_true, decide_eq_true_eq, not_or, Bool.not_eq_true] at no
      cases h
      exact ⟨by simp [reads], no.2, no.1⟩

/-- So settings that nobody reads on the way are as good as not set: the answer is given, and it is the usual one. -/
theorem unread_is_answered (knows : S → Bool) (usual c : S → V) (t : Answer S V A) (same : ∀ s ∈ reads c t, c s = usual s) :
    ours knows usual c t = .ok (run usual t) := by
  cases h : ours knows usual c t with
  | ok a => rw [← given_is_right knows usual c t a h, (unread_changes_nothing t c usual same).1]
  | error s => have r := refused_for_a_reason knows usual c t s h; exact absurd (same s r.1) r.2.1

omit [DecidableEq V] in
/-- A view keeps the settings `v` it was made with, and Spark takes those that it reads when it looks at a plan, and for the others
what the session has now, `c`. When each is refused where it is read and not as usual, what is given is right. `own s`: Spark takes the one of the view. -/
theorem view_is_right (usual v c : S → V) (own : S → Bool) (t : Answer S V A)
    (same : ∀ s ∈ reads usual t, (if own s then v s else c s) = usual s) : run (fun s => if own s then v s else c s) t = run usual t := by
  exact ((unread_changes_nothing t usual _ fun s hs => (same s hs).symm).1).symm

/-- `spark.sql.caseSensitive` is read wherever two names are compared. `low` makes small letters. When no two names of a question and of what it
reads are equal but for that, each comparison gives the same with and without the setting, so it is asked for once, for all of them. -/
theorem letters_do_not_matter {N : Type} (low : N → N) (names : List N) (apart : ∀ a ∈ names, ∀ b ∈ names, low a = low b → a = b) :
    ∀ a ∈ names, ∀ b ∈ names, (low a = low b ↔ a = b) :=
  fun a ha b hb => ⟨apart a ha b hb, fun h => by rw [h]⟩

/-- `tests/settings.py` asks with many settings at once to save time. That many together change nothing does not prove that each of them
changes nothing: two can undo each other. Here the answer is whether two settings are equal. -/
theorem together_proves_nothing : ∃ t : Answer Bool Bool Bool, ∃ usual c : Bool → Bool,
    run c t = run usual t ∧ run (fun s => if s then c s else usual s) t ≠ run usual t :=
  ⟨.read true fun a => .read false fun b => .done (a == b), fun _ => false, fun _ => true, by simp [run]⟩

omit [DecidableEq V] in
/-- What a session says of all its settings is what each of them says, one after the other. When one gets another value, the whole is another one exactly
when that one says something else. So `SET` looks at one setting, however many there are. A setting that is not there says nothing. -/
theorem one_setting_shows {T : Type} (says : S × V → List T) (before after : List (S × V)) (old new : List (S × V)) :
    (before ++ old ++ after).flatMap says = (before ++ new ++ after).flatMap says ↔ old.flatMap says = new.flatMap says := by
  simp [List.flatMap_append]

end Settings
#print axioms Settings.unread_changes_nothing
#print axioms Settings.given_is_right
#print axioms Settings.refused_for_a_reason
#print axioms Settings.unread_is_answered
#print axioms Settings.view_is_right
#print axioms Settings.letters_do_not_matter
#print axioms Settings.together_proves_nothing
#print axioms Settings.one_setting_shows
