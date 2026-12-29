/-!
The proof that the checks of `shield()` accept exactly the values of a type.
1. The definition: what "a value is of a type" means. This is the part to read and agree with.
2. The algorithm: the code of `packages/telefunc/node/server/shield/types/`, written in Lean.
3. The theorems: what is proven about it.
4. The proofs. Lean checks them, so nobody has to read them.
-/
namespace Shield

/-! ## Values: what a request holds after it was read -/

/-- A string. The checks only compare characters, so it doesn't matter which ones there are. -/
abbrev Text := List Char

inductive Num where
  | finite (n : Int)
  | infinite
  | nan
  deriving DecidableEq, Repr

/-- Values that the checks don't look into -/
inductive Kind where
  | date | brokenDate | regExp | bytes | blob | file | stream | function
  /-- An object of a package, for example a channel, by the name of its type -/
  | package (name : Text)
  deriving DecidableEq, Repr

inductive Value where
  | undefined
  | null
  | boolean (b : Bool)
  | number (n : Num)
  | bigint (n : Int)
  | string (s : Text)
  /-- `id` tells two functions, or two files, apart. -/
  | opaque (kind : Kind) (id : Nat)
  | list (items : List Value)
  /-- The object's own fields -/
  | object (fields : List (Text × Value))
  | map (entries : List (Value × Value))
  | set (items : List Value)

/-! ## Types: the table that the build writes (`TypeTable.ts`) -/

/-- The types that the server knows by name -/
inductive Scalar where
  | string | number | boolean | bigint | undefined | null
  | any | never
  /-- `{}` -/
  | nonNullish
  /-- `object` -/
  | nonPrimitive
  /-- What a key of `{ [key: number]: T }` is -/
  | numericString
  | date | regExp | uint8Array | file | blob | readableStream | function
  /-- An object of any package -/
  | instance
  | package (name : Text)
  deriving DecidableEq, Repr

/-- A type by its name, or by its place in the table: this is how a type contains itself. -/
inductive Ref where
  | name (scalar : Scalar)
  | place (n : Nat)
  deriving DecidableEq, Repr

inductive Placeholder where
  | string | number | bigint
  deriving DecidableEq, Repr

inductive Const where
  | string (s : Text) | number (n : Int) | boolean (b : Bool) | bigint (n : Int)
  deriving DecidableEq, Repr

inductive Entry where
  | const (value : Const)
  /-- `a${string}@${number}b`: `a` starts it, `${string}` with the text `@` after it is a part, then the last
  placeholder, and `b` ends it. -/
  | template (start : Text) (parts : List (Placeholder × Text)) (last : Placeholder) (tail : Text)
  | object (fields : List (Text × Ref)) (indexes : List (Ref × Ref))
  /-- `[...first, ...rest[], ...last]` -/
  | list (first : List Ref) (rest : Option Ref) (last : List Ref)
  /-- `item` is the type of `[key, value]`. -/
  | map (item : Ref)
  | set (item : Ref)
  | union (members : List Ref)
  /-- A function or an object of a package, with the types of what a page sends for it later on -/
  | live (value : Ref) (later : List (Text × Ref))
  /-- A type that the build couldn't read -/
  | unreadable
  deriving Repr

abbrev Table := Nat → Entry

/-! # 1. The definition -/

def Const.value : Const → Value
  | .string s => .string s
  | .number n => .number (.finite n)
  | .boolean b => .boolean b
  | .bigint n => .bigint n

section
/-! `writesNumber s`: whether `${n}` writes `s` for some finite number `n`. How JavaScript writes numbers isn't part of
the checks, so everything below holds for every such rule. -/
variable (writesNumber : Text → Bool) (table : Table)

/-- What a placeholder stands for: what `${n}` writes for a string, a number or a bigint -/
def Fills : Placeholder → Text → Prop
  | .string, _ => True
  | .number, s => writesNumber s
  | .bigint, s => ∃ n : Int, (toString n).toList = s

/-- What's between the start and the tail of a template. As for TypeScript, a placeholder ends where the text after it
first occurs, or after one character if another placeholder follows at once. -/
inductive OfParts (last : Placeholder) : List (Placeholder × Text) → Text → Prop where
  | last : Fills writesNumber last s → OfParts last [] s
  | text : text ≠ [] → Fills writesNumber p filled →
      (∀ before after, filled ++ text ++ s = before ++ text ++ after → filled.length ≤ before.length) →
      OfParts last parts s → OfParts last ((p, text) :: parts) (filled ++ text ++ s)
  | char : Fills writesNumber p [c] → OfParts last parts s → OfParts last ((p, []) :: parts) (c :: s)

def OfTemplate (start : Text) (parts : List (Placeholder × Text)) (last : Placeholder) (tail s : Text) : Prop :=
  ∃ middle, s = start ++ middle ++ tail ∧ OfParts writesNumber last parts middle

/-- What each named type is in JavaScript -/
def isOfScalar : Scalar → Value → Bool
  | .any, _ => true
  | .never, _ => false
  | .string, .string _ => true
  -- Not `NaN`, `Infinity` and `-Infinity`, as in Zod
  | .number, .number (.finite _) => true
  | .boolean, .boolean _ => true
  | .bigint, .bigint _ => true
  | .undefined, .undefined => true
  | .null, .null => true
  | .nonNullish, .undefined => false
  | .nonNullish, .null => false
  | .nonNullish, _ => true
  -- Functions too, as for TypeScript
  | .nonPrimitive, .opaque _ _ => true
  | .nonPrimitive, .list _ => true
  | .nonPrimitive, .object _ => true
  | .nonPrimitive, .map _ => true
  | .nonPrimitive, .set _ => true
  | .numericString, .string s => writesNumber s
  -- Not a broken date
  | .date, .opaque .date _ => true
  | .regExp, .opaque .regExp _ => true
  | .uint8Array, .opaque .bytes _ => true
  | .file, .opaque .file _ => true
  -- `File extends Blob`
  | .blob, .opaque .blob _ => true
  | .blob, .opaque .file _ => true
  | .readableStream, .opaque .stream _ => true
  | .function, .opaque .function _ => true
  | .instance, .opaque (.package _) _ => true
  | .package name, .opaque (.package other) _ => name = other
  | _, _ => false

/-- Whether an index signature `{ [key: T]: ... }` is for the field `k` -/
inductive KeyOf : Ref → Text → Prop where
  | scalar : isOfScalar writesNumber s (.string k) → KeyOf (.name s) k
  | const : table n = .const (.string k) → KeyOf (.place n) k
  | template : table n = .template start parts last tail → OfTemplate writesNumber start parts last tail k →
      KeyOf (.place n) k
  | union : table n = .union members → m ∈ members → KeyOf m k → KeyOf (.place n) k

/-- `obj[k]`: a field that isn't there reads as `undefined`. -/
def getField (fields : List (Text × Value)) (k : Text) : Value := (fields.lookup k).getD .undefined

/-- `list[i]`: an item that isn't there reads as `undefined`. -/
def getItem (items : List Value) (i : Nat) : Value := items[i]?.getD .undefined

/-- The types of the field `k` of an object: its own, otherwise that of each index signature for `k`.
`{ [key: string]: T }` doesn't allow `__proto__`: with `Object.assign()` it would replace a prototype. -/
inductive FieldType (types : List (Text × Ref)) (indexes : List (Ref × Ref)) (k : Text) : Ref → Prop where
  | field : types.lookup k = some T → FieldType types indexes k T
  | index : types.lookup k = none → k ≠ "__proto__".toList → (key, T) ∈ indexes → KeyOf writesNumber table key k →
      FieldType types indexes k T

/-- How many items a list has at least, those left out at its end counted -/
def countItems (length : Nat) (first last : List Ref) : Nat := max length (first.length + last.length)

/-- The type of the item `i` in a list of `count` items. Without a `rest`, only `undefined` may follow: an argument
that a page leaves out, `f('a', undefined)`. -/
def itemType (first : List Ref) (rest : Option Ref) (last : List Ref) (count i : Nat) : Ref :=
  if i < first.length then first.getD i (.name .never)
  else if i < count - last.length then rest.getD (.name .undefined)
  else last.getD (i - (count - last.length)) (.name .never)

/-- `v` has everything that a type asks for. It may have fields that the type doesn't declare: `Of` is about them. -/
inductive Fits : Ref → Value → Prop where
  | scalar : isOfScalar writesNumber s v → Fits (.name s) v
  /-- `'a'` -/
  | const : table n = .const c → Fits (.place n) c.value
  /-- `${string}@${string}` -/
  | template : table n = .template start parts last tail → OfTemplate writesNumber start parts last tail s →
      Fits (.place n) (.string s)
  /-- `{ id: number; name?: string; [key: string]: unknown }`, where `name?: string` is `string | undefined` -/
  | object : table n = .object types indexes →
      (∀ k T, types.lookup k = some T → Fits T (getField fields k)) →
      (∀ k v T, (k, v) ∈ fields → FieldType writesNumber table types indexes k T → Fits T v) →
      Fits (.place n) (.object fields)
  /-- `[string, number?, ...boolean[], 'end']` -/
  | list : table n = .list first rest last →
      (∀ i, i < countItems items.length first last →
        Fits (itemType first rest last (countItems items.length first last) i) (getItem items i)) →
      Fits (.place n) (.list items)
  /-- `Map<K, V>` -/
  | map : table n = .map item → (∀ k v, (k, v) ∈ entries → Fits item (.list [k, v])) →
      Fits (.place n) (.map entries)
  /-- `Set<T>` -/
  | set : table n = .set item → (∀ v, v ∈ items → Fits item v) → Fits (.place n) (.set items)
  /-- `A | B` -/
  | union : table n = .union members → m ∈ members → Fits m v → Fits (.place n) v
  /-- `(name: string) => void`, `Channel<string>` -/
  | live : table n = .live value later → Fits value v → Fits (.place n) v

/-- One step into a value -/
inductive Step where
  | field (k : Text)
  /-- The item `i` of a list or a `Set`, or the entry `[key, value]` of a `Map` -/
  | item (i : Nat)
  deriving DecidableEq, Repr

/-- `Inside v step u`: `u` is what `step` leads to in `v`. -/
inductive Inside : Value → Step → Value → Prop where
  | field : (k, u) ∈ fields → Inside (.object fields) (.field k) u
  | item : items[i]? = some u → Inside (.list items) (.item i) u
  | entry : entries[i]? = some (k, u) → Inside (.map entries) (.item i) (.list [k, u])
  | member : items[i]? = some u → Inside (.set items) (.item i) u

/-- `At v path u`: `u` is at the place `path` of `v`. -/
inductive At : Value → List Step → Value → Prop where
  | here : At v [] v
  | inside : Inside v step w → At w path u → At v (step :: path) u

/-- `InsideType T v step U`: the type `T` gives the type `U` to what `step` leads to in `v`. -/
inductive InsideType : Ref → Value → Step → Ref → Prop where
  | field : table n = .object types indexes → FieldType writesNumber table types indexes k T →
      InsideType (.place n) (.object fields) (.field k) T
  | item : table n = .list first rest last →
      InsideType (.place n) (.list items) (.item i) (itemType first rest last (countItems items.length first last) i)
  | entry : table n = .map item → InsideType (.place n) (.map entries) (.item i) item
  | member : table n = .set item → InsideType (.place n) (.set items) (.item i) item
  /-- `any`, `{}` and `object` allow anything inside. -/
  | anything : s = .any ∨ s = .nonNullish ∨ s = .nonPrimitive → InsideType (.name s) v step (.name .any)

/-- `TypeAt T v path U`: the type `T` gives the type `U` to the place `path` of `v`. In a union, only members that `v`
fits as a whole count. So a value of `{ a: 1 } | { b: 2 }` can have both fields, as for TypeScript. -/
inductive TypeAt : Ref → Value → List Step → Ref → Prop where
  | here : TypeAt T v [] T
  | inside : Inside v step u → InsideType writesNumber table T v step U → TypeAt U u path W →
      TypeAt T v (step :: path) W
  | member : table n = .union members → m ∈ members → Fits writesNumber table m v → TypeAt m v path U →
      TypeAt (.place n) v path U

/-- **`v` is of the type `T`:** it has everything that `T` asks for, and `T` gives a type to every place in it. So no
field is there that the type doesn't declare. -/
def Of (T : Ref) (v : Value) : Prop :=
  Fits writesNumber table T v ∧ ∀ path u, At v path u → ∃ U, TypeAt writesNumber table T v path U

/-- The same for a value that is of one of several types, as for a union of them -/
def OfOneOf (Ts : List Ref) (v : Value) : Prop :=
  (∃ T ∈ Ts, Fits writesNumber table T v) ∧
    ∀ path u, At v path u → ∃ T ∈ Ts, Fits writesNumber table T v ∧ ∃ U, TypeAt writesNumber table T v path U

/-- The type at the place `n` of the table is that of a function or of an object of a package. -/
def IsLive (n : Nat) : Prop := ∃ value later, table n = .live value later

/-- **What `shield.type` returns for `v`:** the places that `T` gives a type to, and no others. -/
def Kept (T : Ref) (v w : Value) : Prop :=
  ∀ path, (∃ u, At w path u) ↔ (∃ u, At v path u) ∧ ∃ U, TypeAt writesNumber table T v path U

end

mutual
/-- `Less w v`: `w` is `v` with some fields of its objects left out, and nothing else changed. -/
inductive Less : Value → Value → Prop where
  | same : Less v v
  | list : LessItems fewer items → Less (.list fewer) (.list items)
  | object : LessFields fewer fields → Less (.object fewer) (.object fields)
  | map : LessEntries fewer entries → Less (.map fewer) (.map entries)
  | set : LessItems fewer items → Less (.set fewer) (.set items)
inductive LessItems : List Value → List Value → Prop where
  | nil : LessItems [] []
  | cons : Less w v → LessItems fewer items → LessItems (w :: fewer) (v :: items)
inductive LessFields : List (Text × Value) → List (Text × Value) → Prop where
  | nil : LessFields [] []
  | kept : Less w v → LessFields fewer fields → LessFields ((k, w) :: fewer) ((k, v) :: fields)
  | left : LessFields fewer fields → LessFields fewer ((k, v) :: fields)
inductive LessEntries : List (Value × Value) → List (Value × Value) → Prop where
  | nil : LessEntries [] []
  | cons : Less l k → Less w v → LessEntries fewer entries → LessEntries ((l, w) :: fewer) ((k, v) :: entries)
end

/-- An object has each field once: every JavaScript object does. -/
def Proper (v : Value) : Prop := ∀ path fields, At v path (.object fields) → (fields.map Prod.fst).Nodup

/-- What the build guarantees about the table -/
structure WellMade (table : Table) : Prop where
  /-- `JSON.parse()` gives an object each field once. -/
  once : table n = .object types indexes → (types.map Prod.fst).Nodup
  /-- `FunctionReader.ts` and `TypeReader.ts` write a name there: `function`, `instance`, or a package's. -/
  live : table n = .live value later →
    value = .name .function ∨ value = .name .instance ∨ ∃ name, value = .name (.package name)

/-- Each cycle of the table passes a field or an item: a union doesn't contain itself directly. TypeScript guarantees
it, with the error "Type alias circularly references itself". `rank` is how many unions are inside each other. -/
structure NoLoops (table : Table) (rank : Nat → Nat) (most : Nat) : Prop where
  union : table n = .union members → .place m ∈ members → rank m < rank n
  most : rank n ≤ most

/-! # 2. The algorithm

`fuel` is how many calls may be inside each other. JavaScript has no such number, but Lean only accepts functions that
end. `none` and `running` mean that it wasn't enough: `ends` proves that there's always a number that is. -/

/-- `xs.every(f)` -/
def allOf (f : α → Option Bool) : List α → Option Bool
  | [] => some true
  | x :: xs => match f x with
    | some true => allOf f xs
    | stop => stop

/-- `xs.some(f)` -/
def anyOf (f : α → Option Bool) : List α → Option Bool
  | [] => some false
  | x :: xs => match f x with
    | some false => anyOf f xs
    | stop => stop

/-- `xs.filter(f)` -/
def filterOf (f : α → Option Bool) : List α → Option (List α)
  | [] => some []
  | x :: xs => match f x, filterOf f xs with
    | some true, some kept => some (x :: kept)
    | some false, some kept => some kept
    | _, _ => none

/-- `xs.flatMap(f)` -/
def flatMapOf (f : α → Option (List β)) : List α → Option (List β)
  | [] => some []
  | x :: xs => match f x, flatMapOf f xs with
    | some ys, some others => some (ys ++ others)
    | _, _ => none

/-- What's read: `refused` is a `Refusal`. Lean leaves out which field it names. -/
inductive Read (α : Type) where
  | running | refused | gets (value : α)
  deriving Repr

/-- Reads each item. The first refusal ends it. -/
def readEach (f : α → Read β) : List α → Read (List β)
  | [] => .gets []
  | x :: xs => match f x with
    | .running => .running
    | .refused => .refused
    | .gets y => match readEach f xs with
      | .running => .running
      | .refused => .refused
      | .gets ys => .gets (y :: ys)

/-! ## `isOfTemplate.ts` -/

/-- `rest.indexOf(text)` -/
def indexOf (text : Text) : Text → Option Nat
  | [] => if text.isPrefixOf [] then some 0 else none
  | c :: rest => if text.isPrefixOf (c :: rest) then some 0 else (indexOf text rest).map (· + 1)

/-- Where a placeholder ends that `text` follows -/
def endOf (text rest : Text) : Option Nat :=
  if text = [] then (if rest = [] then none else some 1) else indexOf text rest

/-- `/^(0|-?[1-9]\d*)$/` -/
def isBigintText : Text → Bool
  | ['0'] => true
  | '-' :: c :: rest => c ≠ '0' && c.isDigit && rest.all Char.isDigit
  | c :: rest => c ≠ '0' && c.isDigit && rest.all Char.isDigit
  | [] => false

section
variable (writesNumber : Text → Bool) (table : Table)

/-- `writesNumber` stands for `isNumberText()`, which asks JavaScript itself: `String(Number(text)) === text`. -/
def isOfPlaceholder : Placeholder → Text → Bool
  | .string, _ => true
  | .number, s => writesNumber s
  | .bigint, s => isBigintText s

/-- The loop over the separators -/
def isOfParts (last : Placeholder) : List (Placeholder × Text) → Text → Bool
  | [], rest => isOfPlaceholder writesNumber last rest
  | (p, text) :: parts, rest => match endOf text rest with
    | none => false
    | some i => isOfPlaceholder writesNumber p (rest.take i) && isOfParts last parts (rest.drop (i + text.length))

def isOfTemplate (start : Text) (parts : List (Placeholder × Text)) (last : Placeholder) (tail s : Text) : Bool :=
  if s.length < start.length + tail.length || !start.isPrefixOf s || !tail.isSuffixOf s then false
  else isOfParts writesNumber last parts ((s.drop start.length).take (s.length - tail.length - start.length))

/-! ## `fits()`: whether a value looks like a type from the outside -/

/-- `value === constant` -/
def isConst : Const → Value → Bool
  | .string a, .string b => a = b
  | .number a, .number b => .finite a = b
  | .boolean a, .boolean b => a = b
  | .bigint a, .bigint b => a = b
  | _, _ => false

/-- `isTag()` of `ObjectType.ts`. `undefined` and `null` are constants too. -/
def isTag : Nat → Ref → Option Bool
  | 0, _ => none
  | _ + 1, .name s => some (s = .undefined || s = .null)
  | fuel + 1, .place n => match table n with
    | .const _ => some true
    | .union members => allOf (isTag fuel) members
    | _ => some false

def looksLike : Nat → Ref → Value → Option Bool
  | 0, _, _ => none
  | _ + 1, .name s, v => some (isOfScalar writesNumber s v)
  | fuel + 1, .place n, v => match table n, v with
    | .const c, v => some (isConst c v)
    | .template start parts last tail, .string s => some (isOfTemplate writesNumber start parts last tail s)
    | .object types _, .object fields => match filterOf (fun (_, T) => isTag table fuel T) types with
      | none => none
      | some tags => allOf (fun (k, T) => looksLike fuel T (getField fields k)) tags
    | .list _ _ _, .list _ => some true
    | .map _, .map _ => some true
    | .set _, .set _ => some true
    | .union members, v => anyOf (looksLike fuel · v) members
    | .live value _, v => looksLike fuel value v
    | _, _ => some false

/-- `getTypes()` of `ObjectType.ts`: the types of the field `k` -/
def getTypes (fuel : Nat) (types : List (Text × Ref)) (indexes : List (Ref × Ref)) (k : Text) : Option (List Ref) :=
  match types.lookup k with
  | some T => some [T]
  | none =>
    if k = "__proto__".toList then some []
    else (filterOf (fun (key, _) => looksLike writesNumber table fuel key (.string k)) indexes).map (·.map Prod.snd)

/-! ## `Check.ts`, and `check()` of each type -/

/-- `type.check(value, check) === undefined`: whether `v` is of the type, whatever other fields it has.
`Check.accepts()` remembers the answer, which changes how often it's asked only. A union with one fitting member asks
that one directly, for the message. -/
def accepts : Nat → Ref → Value → Option Bool
  | 0, _, _ => none
  | _ + 1, .name s, v => some (isOfScalar writesNumber s v)
  | fuel + 1, .place n, v => match table n, v with
    | .const c, v => some (isConst c v)
    | .template start parts last tail, .string s => some (isOfTemplate writesNumber start parts last tail s)
    | .object types indexes, .object fields =>
      match allOf (fun (k, T) => accepts fuel T (getField fields k)) types with
      | some true => allOf (fun (k, u) =>
          if (types.lookup k).isSome then some true
          else match getTypes writesNumber table fuel types indexes k with
            | none => none
            | some Us => allOf (accepts fuel · u) Us) fields
      | stop => stop
    | .list first rest last, .list items =>
      let count := countItems items.length first last
      allOf (fun i => accepts fuel (itemType first rest last count i) (getItem items i)) (List.range count)
    | .map item, .map entries => allOf (fun (k, u) => accepts fuel item (.list [k, u])) entries
    | .set item, .set items => allOf (accepts fuel item) items
    | .union members, v => match filterOf (looksLike writesNumber table fuel · v) members with
      | none => none
      | some fitting => anyOf (accepts fuel · v) fitting
    | .live value _, v => accepts fuel value v
    | _, _ => some false

/-- `xs.find(f)` -/
def findOf (f : α → Option Bool) : List α → Option (Option α)
  | [] => some none
  | x :: xs => match f x with
    | none => none
    | some true => some (some x)
    | some false => findOf f xs

/-- `check.foundUndeclared`, after a `check()` that accepts `v`. Types that refused `v` on the way can set it too: then
`readAsAllOf()` runs, which gives the same. -/
def findsUndeclared : Nat → Ref → Value → Option Bool
  | 0, _, _ => none
  | _ + 1, .name _, _ => some false
  | fuel + 1, .place n, v => match table n, v with
    | .object types indexes, .object fields =>
      match anyOf (fun (k, T) => findsUndeclared fuel T (getField fields k)) types with
      | some false => anyOf (fun (k, u) =>
          if (types.lookup k).isSome then some false
          else match getTypes writesNumber table fuel types indexes k with
            | none => none
            | some [] => some true
            | some Us => anyOf (findsUndeclared fuel · u) Us) fields
      | stop => stop
    | .list first rest last, .list items =>
      let count := countItems items.length first last
      anyOf (fun i => findsUndeclared fuel (itemType first rest last count i) (getItem items i)) (List.range count)
    | .map item, .map entries => anyOf (fun (k, u) => findsUndeclared fuel item (.list [k, u])) entries
    | .set item, .set items => anyOf (findsUndeclared fuel item) items
    | .union members, v => match filterOf (looksLike writesNumber table fuel · v) members with
      | none => none
      | some fitting => match findOf (accepts writesNumber table fuel · v) fitting with
        | none => none
        | some none => some false
        | some (some m) => findsUndeclared fuel m v
    | _, _ => some false

/-- `Check.getAccepting()`: `T` itself, or the members that accept the value in place of a union -/
def getAccepting : Nat → Ref → Value → Option (List Ref)
  | 0, _, _ => none
  | fuel + 1, T, v => match T with
    | .name _ => some [T]
    | .place n => match table n with
      | .union members => match filterOf (accepts writesNumber table fuel · v) members with
        | none => none
        | some accepting => flatMapOf (getAccepting fuel · v) accepting
      | _ => some [T]

/-! ## `readValue.ts` -/

/-- The types that `T` gives to the field `k`, to the item `i`, and to the items of a `Map` or a `Set` -/
def getFieldTypes (fuel : Nat) (k : Text) : Ref → Option (List Ref)
  | .name _ => some []
  | .place n => match table n with
    | .object types indexes => getTypes writesNumber table fuel types indexes k
    | _ => some []

def getItemTypes (length i : Nat) : Ref → List Ref
  | .name _ => []
  | .place n => match table n with
    | .list first rest last => [itemType first rest last (countItems length first last) i]
    | _ => []

def getEntryTypes : Ref → List Ref
  | .name _ => []
  | .place n => match table n with
    | .map item => [item]
    | .set item => [item]
    | _ => []

/-- `any`, `{}` and `object`. The code asks it the other way round: whether all types are objects, all are lists, or all
are collections. A value that isn't of `any` can't be of two of these. -/
def allowsAnything : Ref → Bool
  | .name s => s = .any || s = .nonNullish || s = .nonPrimitive
  | .place _ => false

/-- `[key, value]`, read as a list, for `new Map()` -/
def toEntry : Value → Value × Value
  | .list items => (getItem items 0, getItem items 1)
  | _ => (.undefined, .undefined)

/-- Reads the fields of an object. `f` gives `none` for one that's left out. -/
def readFields (f : Text → Value → Read (Option Value)) : List (Text × Value) → Read (List (Text × Value))
  | [] => .gets []
  | (k, u) :: fields => match f k u with
    | .running => .running
    | .refused => .refused
    | .gets read => match readFields f fields, read with
      | .gets others, some w => .gets ((k, w) :: others)
      | .gets others, none => .gets others
      | stop, _ => stop

/-- `FieldReader.readField()`: reads the field `k`, `Ts` being the types of its object, as all types that they give to
it. `read` is `readAsAllOf()`. -/
def readField (drops : Bool) (read : List Ref → Value → Read Value) (fuel : Nat) (Ts : List Ref) (k : Text)
    (u : Value) : Read (Option Value) :=
  match flatMapOf (getFieldTypes writesNumber table fuel k) Ts with
  | none => .running
  | some [] => if drops then .gets none else .refused
  | some Us => match read Us u with
    | .running => .running
    | .refused => .refused
    | .gets w => .gets (some w)

/-- `FieldReader.read()`: reads a value that all `Ts` accept. A field that none of them declares is left out if
`drops` (`shield.type`), else the value is refused (the automatic checks). -/
def readAsAllOf (drops : Bool) : Nat → List Ref → Value → Read Value
  | 0, _, _ => .running
  | fuel + 1, Ts, v => match flatMapOf (getAccepting writesNumber table fuel · v) Ts with
    | none => .running
    | some Ts =>
      if Ts.any allowsAnything then .gets v
      else match v with
        | .object fields =>
          match readFields (readField writesNumber table drops (readAsAllOf drops fuel) fuel Ts) fields with
          | .running => .running
          | .refused => .refused
          | .gets fields => .gets (.object fields)
        | .list items =>
          match readEach (fun (u, i) => readAsAllOf drops fuel (Ts.flatMap (getItemTypes table items.length i)) u)
            items.zipIdx with
          | .running => .running
          | .refused => .refused
          | .gets items => .gets (.list items)
        | .map entries =>
          match readEach (fun (k, u) => readAsAllOf drops fuel (Ts.flatMap (getEntryTypes table)) (.list [k, u]))
            entries with
          | .running => .running
          | .refused => .refused
          | .gets items => .gets (.map (items.map toEntry))
        | .set items =>
          match readEach (readAsAllOf drops fuel (Ts.flatMap (getEntryTypes table))) items with
          | .running => .running
          | .refused => .refused
          | .gets items => .gets (.set items)
        | v => .gets v

/-- `readValue()` for a union of `Ts` -/
def readAsOneOf (drops : Bool) (fuel : Nat) (Ts : List Ref) (v : Value) : Read Value :=
  match filterOf (accepts writesNumber table fuel · v) Ts with
  | none => .running
  | some [] => .refused
  | some (T :: others) => match findsUndeclared writesNumber table fuel T v with
    | none => .running
    | some false => .gets v
    | some true => readAsAllOf writesNumber table drops fuel (T :: others) v

/-- `readValue(type, value, refuseUndeclared)`, and with `dropUndeclared` if `drops` -/
def read (drops : Bool) (fuel : Nat) (T : Ref) (v : Value) : Read Value :=
  readAsOneOf writesNumber table drops fuel [T] v

/-! ## `findLiveTypes.ts` and `LaterCheck.ts` -/

def under (step : Step) (found : List (List Step × Value × Nat)) : List (List Step × Value × Nat) :=
  found.map fun (path, live) => (step :: path, live)

/-- The functions and the objects of packages in `v`: where each is, and the place of its type in the table. `walk()`
has a list of what's left and remembers what it has seen, which changes the order only. -/
def findLiveTypes : Nat → Ref → Value → Option (List (List Step × Value × Nat))
  | 0, _, _ => none
  | _ + 1, .name _, _ => some []
  | fuel + 1, .place n, v => match table n, v with
    | .live _ _, v => some [([], v, n)]
    | .union members, v => match filterOf (accepts writesNumber table fuel · v) members with
      | none => none
      | some accepting => flatMapOf (findLiveTypes fuel · v) accepting
    | .object types indexes, .object fields => flatMapOf (fun (k, u) =>
        match getTypes writesNumber table fuel types indexes k with
        | none => none
        | some Us => (flatMapOf (findLiveTypes fuel · u) Us).map (under (.field k))) fields
    | .list first rest last, .list items => flatMapOf (fun (u, i) =>
        (findLiveTypes fuel (itemType first rest last (countItems items.length first last) i) u).map (under (.item i)))
        items.zipIdx
    | .map item, .map entries => flatMapOf (fun ((k, u), i) =>
        (findLiveTypes fuel item (.list [k, u])).map (under (.item i))) entries.zipIdx
    | .set item, .set items => flatMapOf (fun (u, i) =>
        (findLiveTypes fuel item u).map (under (.item i))) items.zipIdx
    | _, _ => some []

/-- The types that the places `ns` of the table give to what a page sends under `name`: `return`, `data`, ... -/
def getLaterTypes (ns : List Nat) (name : Text) : List Ref :=
  ns.filterMap fun n => match table n with
    | .live _ later => later.lookup name
    | _ => none

/-- Whether what a page sends under `name` gets through, for a value whose types are `ns`. A name that none of them has
isn't checked. -/
def checkLater (fuel : Nat) (ns : List Nat) (name : Text) (v : Value) : Read Value :=
  match getLaterTypes table ns name with
  | [] => .gets v
  | Ts => readAsOneOf writesNumber table false fuel Ts v

end

/-! # 3. The theorems

`theorem x : X` at the end of the file is the proof of `X`. Each holds for every table that the build can write, and for
every value of any size. `read … = .gets w` says that the check accepts `v` and that the telefunction gets `w`. -/

/-- **The automatic checks accept a value exactly when it's of the type.** The telefunction gets the value itself. -/
def Exact : Prop := ∀ writesNumber table fuel T v, WellMade table → Proper v →
  (∀ w, read writesNumber table false fuel T v = .gets w → w = v ∧ Of writesNumber table T v) ∧
  (read writesNumber table false fuel T v = .refused → ¬ Of writesNumber table T v)

/-- **What `shield.type` returns** is of the type. It's `v` without the fields that the type doesn't declare, and with
all others. It refuses only a value that lacks something. -/
def Drops : Prop := ∀ writesNumber table fuel T v, WellMade table → Proper v →
  (∀ w, read writesNumber table true fuel T v = .gets w →
    Of writesNumber table T w ∧ Less w v ∧ Kept writesNumber table T v w) ∧
  (read writesNumber table true fuel T v = .refused → ¬ Fits writesNumber table T v)

/-- A value of the type is returned as it is: also what `shield.type` returned, read again. -/
def DropsNothingElse : Prop := ∀ writesNumber table fuel T v w, WellMade table → Proper v → Of writesNumber table T v →
  read writesNumber table true fuel T v = .gets w → w = v

/-- **Each function, channel or object of a package in an accepted value is found, with each type that its place
has.** No other is: not that of a union member which refuses the value. -/
def FindsLive : Prop := ∀ writesNumber table fuel T v found, WellMade table → Proper v → Fits writesNumber table T v →
  findLiveTypes writesNumber table fuel T v = some found →
  ∀ path u n, (path, u, n) ∈ found ↔ At v path u ∧ TypeAt writesNumber table T v path (.place n) ∧ IsLive table n

/-- **None goes without a type:** it's found, unless its type is only a name, for example `Function` or `any`. Such a
type says nothing about what follows. -/
def ForgetsNone : Prop := ∀ writesNumber table fuel T v found, WellMade table → Proper v → Of writesNumber table T v →
  findLiveTypes writesNumber table fuel T v = some found → ∀ path kind id, At v path (.opaque kind id) →
  (∃ n, (path, .opaque kind id, n) ∈ found) ∨ ∃ s, TypeAt writesNumber table T v path (.name s)

/-- **What a page sends for it later on is of the type that one of its places gives it.** Nothing is checked only if no
place gives it a type. -/
def ChecksWhatFollows : Prop := ∀ writesNumber table fuel ns name v w, WellMade table → Proper v →
  checkLater writesNumber table fuel ns name v = .gets w → w = v ∧
    ((∃ T, T ∈ getLaterTypes table ns name) → OfOneOf writesNumber table (getLaterTypes table ns name) v)

/-- **It ends:** there is an amount of fuel that is enough for a value, and so is any larger one. -/
def Ends : Prop := ∀ writesNumber table rank most, WellMade table → NoLoops table rank most → ∀ T v, ∃ enough,
  ∀ fuel, enough ≤ fuel → ∀ drops, read writesNumber table drops fuel T v ≠ .running ∧
    findLiveTypes writesNumber table fuel T v ≠ none

/-! # 4. The proofs -/

/-! ## Lists -/

theorem allOf_true {f : α → Option Bool} : ∀ {xs}, allOf f xs = some true ↔ ∀ x ∈ xs, f x = some true
  | [] => by simp [allOf]
  | x :: xs => by
    have := allOf_true (f := f) (xs := xs)
    unfold allOf; split <;> simp_all

theorem allOf_false {f : α → Option Bool} : ∀ {xs}, allOf f xs = some false → ∃ x ∈ xs, f x = some false
  | [], h => by simp [allOf] at h
  | x :: xs, h => by
    have := allOf_false (f := f) (xs := xs)
    unfold allOf at h; split at h <;> simp_all

theorem allOf_none {f : α → Option Bool} : ∀ {xs}, allOf f xs = none → ∃ x ∈ xs, f x = none
  | [], h => by simp [allOf] at h
  | x :: xs, h => by
    have := allOf_none (f := f) (xs := xs)
    unfold allOf at h; split at h <;> simp_all

theorem anyOf_true {f : α → Option Bool} : ∀ {xs}, anyOf f xs = some true → ∃ x ∈ xs, f x = some true
  | [], h => by simp [anyOf] at h
  | x :: xs, h => by
    have := anyOf_true (f := f) (xs := xs)
    unfold anyOf at h; split at h <;> simp_all

theorem anyOf_false {f : α → Option Bool} : ∀ {xs}, anyOf f xs = some false → ∀ x ∈ xs, f x = some false
  | [], h => by simp
  | x :: xs, h => by
    have := anyOf_false (f := f) (xs := xs)
    unfold anyOf at h; split at h <;> simp_all

theorem anyOf_none {f : α → Option Bool} : ∀ {xs}, anyOf f xs = none → ∃ x ∈ xs, f x = none
  | [], h => by simp [anyOf] at h
  | x :: xs, h => by
    have := anyOf_none (f := f) (xs := xs)
    unfold anyOf at h; split at h <;> simp_all

theorem filterOf_some {f : α → Option Bool} : ∀ {xs ys}, filterOf f xs = some ys →
    (∀ x, x ∈ ys ↔ x ∈ xs ∧ f x = some true) ∧ ∀ x ∈ xs, ∃ b, f x = some b
  | [], ys, h => by simp [filterOf] at h; subst h; simp
  | x :: xs, ys, h => by
    unfold filterOf at h; split at h
    · rename_i kept h1 h2
      have := filterOf_some h2
      simp at h; subst h
      simp only [List.mem_cons]
      refine ⟨fun y => ⟨?_, ?_⟩, ?_⟩ <;> grind
    · rename_i kept h1 h2
      have := filterOf_some h2
      simp at h; subst h
      simp only [List.mem_cons]
      refine ⟨fun y => ⟨?_, ?_⟩, ?_⟩ <;> grind
    · simp at h

theorem filterOf_none {f : α → Option Bool} : ∀ {xs}, filterOf f xs = none → ∃ x ∈ xs, f x = none
  | [], h => by simp [filterOf] at h
  | x :: xs, h => by
    unfold filterOf at h; split at h
    · simp at h
    · simp at h
    · rename_i h1 h2
      by_cases hx : f x = none
      · exact ⟨x, by simp, hx⟩
      · have : filterOf f xs = none := by
          cases hf : filterOf f xs with
          | none => rfl
          | some kept =>
            cases hb : f x with
            | none => exact absurd hb hx
            | some b => cases b <;> simp_all
        obtain ⟨y, hy, e⟩ := filterOf_none this
        exact ⟨y, by simp [hy], e⟩

theorem flatMapOf_some {f : α → Option (List β)} : ∀ {xs ys}, flatMapOf f xs = some ys →
    (∀ y, y ∈ ys ↔ ∃ x ∈ xs, ∃ zs, f x = some zs ∧ y ∈ zs) ∧ ∀ x ∈ xs, ∃ zs, f x = some zs
  | [], ys, h => by simp [flatMapOf] at h; subst h; simp
  | x :: xs, ys, h => by
    unfold flatMapOf at h; split at h
    · rename_i zs others h1 h2
      have := flatMapOf_some h2
      simp at h; subst h
      simp only [List.mem_cons, List.mem_append]
      refine ⟨fun y => ⟨?_, ?_⟩, ?_⟩ <;> grind
    · simp at h

theorem flatMapOf_none {f : α → Option (List β)} : ∀ {xs}, flatMapOf f xs = none → ∃ x ∈ xs, f x = none
  | [], h => by simp [flatMapOf] at h
  | x :: xs, h => by
    unfold flatMapOf at h; split at h
    · simp at h
    · rename_i h1
      cases hx : f x with
      | none => exact ⟨x, by simp, hx⟩
      | some zs =>
        have : flatMapOf f xs = none := by
          cases hf : flatMapOf f xs with
          | none => rfl
          | some kept => exact absurd hf (h1 _ _ hx)
        obtain ⟨y, hy, e⟩ := flatMapOf_none this
        exact ⟨y, by simp [hy], e⟩

theorem lookup_mem [BEq α] [LawfulBEq α] : ∀ {l : List (α × β)} {k v}, l.lookup k = some v → (k, v) ∈ l
  | [], _, _, h => by simp at h
  | (k', v') :: l, k, v, h => by
    simp only [List.lookup_cons] at h
    split at h
    · simp_all
    · exact List.mem_cons_of_mem _ (lookup_mem h)

theorem lookup_none [BEq α] [LawfulBEq α] : ∀ {l : List (α × β)} {k}, l.lookup k = none → ∀ v, (k, v) ∉ l
  | [], _, _, _ => by simp
  | (k', v') :: l, k, h, v => by
    simp only [List.lookup_cons] at h
    split at h
    · simp at h
    · rename_i hk
      have := lookup_none h v
      simp_all

theorem mem_lookup [BEq α] [LawfulBEq α] : ∀ {l : List (α × β)} {k v}, (l.map Prod.fst).Nodup → (k, v) ∈ l →
    l.lookup k = some v
  | [], _, _, _, h => by simp at h
  | (k', v') :: l, k, v, hn, h => by
    simp only [List.map_cons, List.nodup_cons] at hn
    simp only [List.lookup_cons]
    rcases List.mem_cons.mp h with e | e
    · cases e; simp
    · have ne : (k == k') = false := by
        rw [beq_eq_false_iff_ne]
        intro e'; subst e'
        exact hn.1 (List.mem_map.mpr ⟨(k, v), e, rfl⟩)
      rw [ne]; exact mem_lookup hn.2 e

/-! ## What `${n}` writes for a bigint -/

theorem digitChar_of (c : Char) (h : c.isDigit) : Nat.digitChar (c.toNat - 48) = c := by
  have h1 : 48 ≤ c.toNat ∧ c.toNat ≤ 57 := by
    simp only [Char.isDigit, Bool.and_eq_true, decide_eq_true_eq] at h
    exact ⟨h.1, h.2⟩
  have all : ∀ n, n < 10 → Nat.digitChar n = Char.ofNat (n + 48) := by decide
  rw [all _ (by omega), show c.toNat - 48 + 48 = c.toNat by omega, Char.ofNat_toNat]

theorem digit_lt (c : Char) (h : c.isDigit) : c.toNat - 48 < 10 := by
  simp only [Char.isDigit, Bool.and_eq_true, decide_eq_true_eq] at h
  have : c.toNat ≤ 57 := h.2
  omega

/-- The number that starts with `n` and goes on with the digits `cs` -/
def withDigits (n : Nat) (cs : Text) : Nat := cs.foldl (fun n c => n * 10 + (c.toNat - 48)) n

theorem toDigits_withDigits : ∀ (cs : Text) (n : Nat), 0 < n → cs.all Char.isDigit →
    Nat.toDigits 10 (withDigits n cs) = Nat.toDigits 10 n ++ cs
  | [], n, _, _ => by simp [withDigits]
  | c :: cs, n, hn, h => by
    simp only [List.all_cons, Bool.and_eq_true] at h
    have ih := toDigits_withDigits cs (n * 10 + (c.toNat - 48)) (by omega) h.2
    have hd := digit_lt c h.1
    have : Nat.toDigits 10 (n * 10 + (c.toNat - 48)) = Nat.toDigits 10 n ++ [c] := by
      rw [Nat.toDigits_of_base_le (by omega) (by omega)]
      rw [show (n * 10 + (c.toNat - 48)) / 10 = n by omega,
        show (n * 10 + (c.toNat - 48)) % 10 = c.toNat - 48 by omega, digitChar_of c h.1]
    simp only [withDigits, List.foldl_cons] at ih ⊢
    rw [ih, this]; simp

/-- What a number above 0 is written as -/
def IsNumeral : Text → Prop
  | c :: rest => c ≠ '0' ∧ c.isDigit ∧ rest.all Char.isDigit
  | [] => False

theorem isNumeral_toDigits (n : Nat) (h : 0 < n) : IsNumeral (Nat.toDigits 10 n) := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
    by_cases hn : n < 10
    · rw [Nat.toDigits_of_lt_base hn]
      have all : ∀ n, n < 10 → 0 < n → n.digitChar ≠ '0' ∧ n.digitChar.isDigit := by decide
      exact ⟨(all n hn h).1, (all n hn h).2, rfl⟩
    · have hall : ∀ c ∈ Nat.toDigits 10 n, c.isDigit := fun c hc => Nat.isDigit_of_mem_toDigits (by omega) (by omega) hc
      have hi := ih (n / 10) (by omega) (by omega)
      rw [Nat.toDigits_of_base_le (by omega) (by omega)] at hall ⊢
      cases hd : Nat.toDigits 10 (n / 10) with
      | nil => rw [hd] at hi; exact hi.elim
      | cons c rest =>
        rw [hd] at hi hall
        refine ⟨hi.1, hi.2.1, ?_⟩
        rw [List.all_eq_true]
        exact fun d hd => hall d (List.mem_cons_of_mem _ hd)

theorem numeral_iff (s : Text) : IsNumeral s ↔ ∃ n : Nat, 0 < n ∧ Nat.toDigits 10 n = s := by
  constructor
  · intro h
    cases s with
    | nil => exact h.elim
    | cons c rest =>
      obtain ⟨h0, h1, h2⟩ := h
      have hp : 0 < c.toNat - 48 := by
        rcases Nat.eq_zero_or_pos (c.toNat - 48) with e | e
        · have := digitChar_of c h1
          rw [e] at this
          exact absurd this.symm h0
        · exact e
      have := toDigits_withDigits rest (c.toNat - 48) hp h2
      refine ⟨withDigits (c.toNat - 48) rest, ?_, ?_⟩
      · rcases Nat.eq_zero_or_pos (withDigits (c.toNat - 48) rest) with e | e
        · rw [e, Nat.toDigits_of_lt_base (digit_lt c h1), digitChar_of c h1, Nat.toDigits_zero] at this
          exact absurd (List.cons.inj this).1.symm h0
        · exact e
      · rw [this, Nat.toDigits_of_lt_base (digit_lt c h1), digitChar_of c h1]; rfl
  · rintro ⟨n, hn, rfl⟩; exact isNumeral_toDigits n hn

theorem isBigintText_iff_numeral (s : Text) :
    isBigintText s ↔ s = ['0'] ∨ IsNumeral s ∨ ∃ t, s = '-' :: t ∧ IsNumeral t := by
  unfold isBigintText
  split
  · simp
  · rename_i c rest
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    constructor
    · exact fun h => .inr (.inr ⟨_, rfl, h.1.1, h.1.2, h.2⟩)
    · rintro (h | h | ⟨t, h, ht⟩)
      · exact absurd (List.cons.inj h).1 (by decide)
      · exact absurd h.2.1 (by decide)
      · cases h; exact ⟨⟨ht.1, ht.2.1⟩, ht.2.2⟩
  · rename_i c rest h1 h2
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    constructor
    · exact fun h => .inr (.inl ⟨h.1.1, h.1.2, h.2⟩)
    · rintro (h | h | ⟨t, h, ht⟩)
      · exact (h1 (List.cons.inj h).1 (List.cons.inj h).2).elim
      · exact ⟨⟨h.1, h.2.1⟩, h.2.2⟩
      · cases t with
        | nil => exact ht.elim
        | cons d t => exact (h2 d t (List.cons.inj h).1 (List.cons.inj h).2).elim
  · simp [IsNumeral]

theorem isBigintText_iff (s : Text) : isBigintText s ↔ ∃ n : Int, (toString n).toList = s := by
  have pos (n : Nat) : (toString (Int.ofNat n)).toList = Nat.toDigits 10 n := Nat.toList_repr
  have neg (n : Nat) : (toString (Int.negSucc n)).toList = '-' :: Nat.toDigits 10 (n + 1) := by
    show ("-" ++ Nat.repr (n + 1)).toList = _
    rw [String.toList_append, Nat.toList_repr]; rfl
  rw [isBigintText_iff_numeral]
  constructor
  · rintro (h | h | ⟨t, h, ht⟩)
    · exact ⟨Int.ofNat 0, by rw [pos, h, Nat.toDigits_zero]⟩
    · obtain ⟨n, _, e⟩ := (numeral_iff s).mp h
      exact ⟨Int.ofNat n, by rw [pos, e]⟩
    · obtain ⟨n, hn, e⟩ := (numeral_iff t).mp ht
      refine ⟨Int.negSucc (n - 1), ?_⟩
      rw [neg, show n - 1 + 1 = n by omega, e, h]
  · rintro ⟨n, rfl⟩
    cases n with
    | ofNat n =>
      rw [pos]
      rcases Nat.eq_zero_or_pos n with e | e
      · subst e; exact .inl (Nat.toDigits_zero 10)
      · exact .inr (.inl (isNumeral_toDigits n e))
    | negSucc n => rw [neg]; exact .inr (.inr ⟨_, rfl, isNumeral_toDigits _ (by omega)⟩)

/-! ## Templates -/

theorem indexOf_some {text : Text} : ∀ {rest i}, indexOf text rest = some i →
    (∃ after, rest = rest.take i ++ text ++ after ∧ rest.drop (i + text.length) = after ∧ i ≤ rest.length) ∧
    ∀ before after, rest = before ++ text ++ after → i ≤ before.length
  | [], i, h => by
    unfold indexOf at h; split at h
    · rename_i hp
      simp at h hp; subst h; subst hp; simp
    · simp at h
  | c :: rest, i, h => by
    unfold indexOf at h; split at h
    · rename_i hp
      simp only [Option.some.injEq] at h; subst h
      obtain ⟨after, e⟩ := List.isPrefixOf_iff_prefix.mp hp
      refine ⟨⟨after, ?_, ?_, by simp⟩, by simp⟩
      · simp [e]
      · rw [← e]; simp
    · rename_i hp
      cases hi : indexOf text rest with
      | none => simp [hi] at h
      | some j =>
        simp [hi] at h; subst h
        obtain ⟨⟨after, e1, e2, e3⟩, hmin⟩ := indexOf_some hi
        refine ⟨⟨after, ?_, ?_, by simp; exact e3⟩, ?_⟩
        · simp only [List.take_succ_cons, List.cons_append]; rw [← e1]
        · rw [show j + 1 + text.length = (j + text.length) + 1 by omega, List.drop_succ_cons]; exact e2
        · intro before after' e
          cases before with
          | nil => exact absurd (List.isPrefixOf_iff_prefix.mpr ⟨after', by simpa using e.symm⟩) hp
          | cons d before =>
            simp only [List.cons_append, List.cons.injEq] at e
            have := hmin before after' e.2
            simp; omega

theorem indexOf_none {text : Text} : ∀ {rest}, indexOf text rest = none → ∀ before after, rest ≠ before ++ text ++ after
  | [], h, before, after, e => by
    unfold indexOf at h; split at h
    · simp at h
    · rename_i hp; simp at e hp; simp_all
  | c :: rest, h, before, after, e => by
    unfold indexOf at h; split at h
    · simp at h
    · rename_i hp
      cases before with
      | nil => exact absurd (List.isPrefixOf_iff_prefix.mpr ⟨after, by simpa using e.symm⟩) hp
      | cons d before =>
        simp only [List.cons_append, List.cons.injEq] at e
        have hi : indexOf text rest = none := by
          cases hi : indexOf text rest with
          | none => rfl
          | some j => simp [hi] at h
        exact indexOf_none hi before after e.2

theorem isOfPlaceholder_iff : isOfPlaceholder writesNumber p s ↔ Fills writesNumber p s := by
  cases p <;> simp [isOfPlaceholder, Fills, isBigintText_iff]

theorem ofParts_cons (h : OfParts writesNumber last ((p, text) :: parts) s) :
    (text ≠ [] ∧ ∃ filled r, s = filled ++ text ++ r ∧ Fills writesNumber p filled ∧
      (∀ before after, filled ++ text ++ r = before ++ text ++ after → filled.length ≤ before.length) ∧
      OfParts writesNumber last parts r) ∨
    (text = [] ∧ ∃ c r, s = c :: r ∧ Fills writesNumber p [c] ∧ OfParts writesNumber last parts r) := by
  generalize hq : (p, text) :: parts = q at h
  cases h with
  | last => cases hq
  | text a b c d => cases hq; exact .inl ⟨a, _, _, rfl, b, c, d⟩
  | char a b => cases hq; exact .inr ⟨rfl, _, _, rfl, a, b⟩

theorem isOfParts_iff : ∀ {parts s}, isOfParts writesNumber last parts s ↔ OfParts writesNumber last parts s
  | [], s => by
    simp only [isOfParts, isOfPlaceholder_iff]
    exact ⟨.last, fun h => by cases h; assumption⟩
  | (p, text) :: parts, s => by
    unfold isOfParts endOf
    by_cases ht : text = []
    · subst ht
      cases s with
      | nil =>
        simp only [ite_true, Bool.false_eq_true, false_iff]
        intro h
        rcases ofParts_cons h with ⟨h, _⟩ | ⟨_, c, r, h, _⟩
        · exact h rfl
        · cases h
      | cons c s =>
        simp only [ite_true, reduceCtorEq, ite_false, List.take_succ_cons, List.take_zero, Bool.and_eq_true,
          isOfPlaceholder_iff, List.length_nil, List.drop_succ_cons, List.drop_zero, isOfParts_iff]
        constructor
        · exact fun ⟨a, b⟩ => .char a b
        · intro h
          rcases ofParts_cons h with ⟨h, _⟩ | ⟨_, c, r, h, a, b⟩
          · exact absurd rfl h
          · cases h; exact ⟨a, b⟩
    · simp only [ht, ite_false]
      split
      · rename_i hi
        simp only [Bool.false_eq_true, false_iff]
        intro h
        rcases ofParts_cons h with ⟨_, filled, r, h, _⟩ | ⟨h, _⟩
        · exact indexOf_none hi _ _ h
        · exact ht h
      · rename_i i hi
        obtain ⟨⟨after, e1, e2, e3⟩, hmin⟩ := indexOf_some hi
        simp only [Bool.and_eq_true, isOfPlaceholder_iff, isOfParts_iff, e2]
        constructor
        · rintro ⟨a, b⟩
          rw [e1]
          refine .text ht a (fun before after' e => ?_) b
          have := hmin before after' (e1.trans e)
          simp; omega
        · intro h
          rcases ofParts_cons h with ⟨_, filled, r, hs, hf, hm, hr⟩ | ⟨h, _⟩
          · have h1 := hmin filled r hs
            have h2 := hm (s.take i) after (by rw [← hs]; exact e1)
            have h3 : i = filled.length := by simp at h2; omega
            subst h3
            have e : filled ++ text ++ r = s.take filled.length ++ text ++ after := by rw [← hs]; exact e1
            simp only [List.append_assoc] at e
            obtain ⟨a, b⟩ := List.append_inj e (by simp; omega)
            rw [← a, ← List.append_cancel_left b]
            exact ⟨hf, hr⟩
          · exact absurd h ht

theorem isOfTemplate_iff : isOfTemplate writesNumber start parts last tail s ↔
    OfTemplate writesNumber start parts last tail s := by
  unfold isOfTemplate OfTemplate
  split
  · rename_i h
    simp only [Bool.false_eq_true, false_iff]
    rintro ⟨middle, rfl, _⟩
    simp only [List.append_assoc, List.length_append, Bool.or_eq_true, decide_eq_true_eq, Bool.not_eq_eq_eq_not,
      Bool.not_true] at h
    rcases h with (h | h) | h
    · omega
    · rw [List.isPrefixOf_iff_prefix.mpr (List.prefix_append _ _)] at h; cases h
    · rw [List.isSuffixOf_iff_suffix.mpr ⟨start ++ middle, by simp⟩] at h; cases h
  · rename_i h
    simp only [Bool.or_eq_true, decide_eq_true_eq, Bool.not_eq_eq_eq_not, Bool.not_true, not_or, Nat.not_lt,
      Bool.not_eq_false] at h
    obtain ⟨⟨h1, h2⟩, h3⟩ := h
    obtain ⟨r, rfl⟩ := List.isPrefixOf_iff_prefix.mp h2
    have h3 := List.isSuffixOf_iff_suffix.mp h3
    simp only [List.length_append] at h1
    have : tail <:+ r := List.suffix_of_suffix_length_le h3 (List.suffix_append _ _) (by omega)
    obtain ⟨m, rfl⟩ := this
    rw [isOfParts_iff]
    have hm : ((start ++ (m ++ tail)).drop start.length).take
        ((start ++ (m ++ tail)).length - tail.length - start.length) = m := by
      simp only [List.drop_left, List.length_append]
      rw [show start.length + (m.length + tail.length) - tail.length - start.length = m.length by omega]
      simp
    rw [hm]
    constructor
    · exact fun h => ⟨m, by simp, h⟩
    · rintro ⟨m', e, h⟩
      have : m = m' := by
        simp only [List.append_assoc] at e
        exact List.append_cancel_right (List.append_cancel_left e)
      exact this ▸ h

/-! ## Values -/

theorem Proper.inside (h : Proper v) (i : Inside v s u) : Proper u :=
  fun path fields a => h (s :: path) fields (.inside i a)

theorem proper_undefined : Proper .undefined := by
  intro path fields h
  cases h with
  | inside i _ => cases i

theorem getField_of_mem (h : Proper (.object fields)) (m : (k, u) ∈ fields) : getField fields k = u := by
  simp [getField, mem_lookup (h [] fields .here) m]

theorem getField_or (fields : List (Text × Value)) (k : Text) :
    (k, getField fields k) ∈ fields ∨ ((∀ u, (k, u) ∉ fields) ∧ getField fields k = .undefined) := by
  unfold getField
  cases h : fields.lookup k with
  | none => exact .inr ⟨lookup_none h, rfl⟩
  | some u => exact .inl (lookup_mem h)

theorem proper_getField (h : Proper (.object fields)) (k : Text) : Proper (getField fields k) := by
  rcases getField_or fields k with m | ⟨_, e⟩
  · exact h.inside (.field m)
  · rw [e]; exact proper_undefined

theorem proper_getItem (h : Proper (.list items)) (i : Nat) : Proper (getItem items i) := by
  unfold getItem
  cases e : items[i]? with
  | none => exact proper_undefined
  | some u => exact h.inside (.item e)

theorem inside_unique (h : Proper v) (a : Inside v s u) (b : Inside v s w) : u = w := by
  cases a with
  | field a => cases b with | field b => rw [← getField_of_mem h a, ← getField_of_mem h b]
  | item a => cases b with | item b => simpa [a] using b
  | entry a => cases b with | entry b => rw [a] at b; cases b; rfl
  | member a => cases b with | member b => simpa [a] using b

mutual
theorem Less.proper_keys : Less w v → ∀ path fields, At w path (.object fields) →
    ∃ all, At v path (.object all) ∧ (fields.map Prod.fst).Sublist (all.map Prod.fst)
  | .same, _, fields, a => ⟨fields, a, List.Sublist.refl _⟩
  | .list h, _, _, .inside (.item i) a =>
    let ⟨_, j, all, b, s⟩ := h.proper_keys _ _ _ _ i a
    ⟨all, .inside (.item j) b, s⟩
  | .set h, _, _, .inside (.member i) a =>
    let ⟨_, j, all, b, s⟩ := h.proper_keys _ _ _ _ i a
    ⟨all, .inside (.member j) b, s⟩
  | .object h, _, _, .here => ⟨_, .here, h.keys⟩
  | .object h, _, _, .inside (.field i) a =>
    let ⟨_, j, all, b, s⟩ := h.proper_keys _ _ _ _ i a
    ⟨all, .inside (.field j) b, s⟩
  | .map h, _, _, .inside (.entry i) a =>
    let ⟨_, _, j, all, b, s⟩ := h.proper_keys _ _ _ _ _ i a
    ⟨all, .inside (.entry j) b, s⟩
theorem LessItems.proper_keys : LessItems ws vs → ∀ (i : Nat) w path fields, ws[i]? = some w →
    At w path (.object fields) →
    ∃ v : Value, vs[i]? = some v ∧ ∃ all, At v path (.object all) ∧ (fields.map Prod.fst).Sublist (all.map Prod.fst)
  | .nil, i, _, _, _, h, _ => by simp at h
  | .cons h _, 0, _, _, _, e, a => by
    simp at e; subst e
    exact ⟨_, rfl, h.proper_keys _ _ a⟩
  | .cons _ h, i + 1, _, _, _, e, a => by
    simp at e
    obtain ⟨v, e', r⟩ := h.proper_keys i _ _ _ e a
    exact ⟨v, by simpa using e', r⟩
theorem LessFields.keys : LessFields ws vs → (ws.map Prod.fst).Sublist (vs.map Prod.fst)
  | .nil => List.Sublist.refl _
  | .kept _ h => by simp only [List.map_cons]; exact List.Sublist.cons_cons _ h.keys
  | .left h => by rw [List.map_cons]; exact h.keys.cons _
theorem LessFields.proper_keys : LessFields ws vs → ∀ (k : Text) w path fields, (k, w) ∈ ws →
    At w path (.object fields) →
    ∃ v : Value, (k, v) ∈ vs ∧ ∃ all, At v path (.object all) ∧ (fields.map Prod.fst).Sublist (all.map Prod.fst)
  | .nil, _, _, _, _, h, _ => by simp at h
  | .kept h hs, k, w, path, fields, e, a => by
    rcases List.mem_cons.mp e with e | e
    · cases e; exact ⟨_, List.mem_cons_self, h.proper_keys _ _ a⟩
    · obtain ⟨v, m, r⟩ := hs.proper_keys k w path fields e a
      exact ⟨v, List.mem_cons_of_mem _ m, r⟩
  | .left hs, k, w, path, fields, e, a => by
    obtain ⟨v, m, r⟩ := hs.proper_keys k w path fields e a
    exact ⟨v, List.mem_cons_of_mem _ m, r⟩
theorem LessEntries.proper_keys : LessEntries ws vs → ∀ (i : Nat) l w path fields, ws[i]? = some (l, w) →
    At (.list [l, w]) path (.object fields) →
    ∃ k v : Value, vs[i]? = some (k, v) ∧ ∃ all, At (.list [k, v]) path (.object all) ∧
      (fields.map Prod.fst).Sublist (all.map Prod.fst)
  | .nil, i, _, _, _, _, h, _ => by simp at h
  | .cons h1 h2 _, 0, _, _, _, _, e, a => by
    simp at e; obtain ⟨rfl, rfl⟩ := e
    refine ⟨_, _, rfl, ?_⟩
    cases a with
    | inside i a => cases i with | item i =>
      rename_i i'
      match i', i with
      | 0, i => simp at i; subst i; obtain ⟨all, b, s⟩ := h1.proper_keys _ _ a
                exact ⟨all, .inside (.item (by rfl)) b, s⟩
      | 1, i => simp at i; subst i; obtain ⟨all, b, s⟩ := h2.proper_keys _ _ a
                exact ⟨all, .inside (.item (by rfl)) b, s⟩
      | i' + 2, i => simp at i
  | .cons _ _ h, i + 1, _, _, _, _, e, a => by
    simp at e
    obtain ⟨k, v, e', r⟩ := h.proper_keys i _ _ _ _ e a
    exact ⟨k, v, by simpa using e', r⟩
end

theorem Less.proper (h : Less w v) (p : Proper v) : Proper w := fun path fields a =>
  let ⟨all, b, s⟩ := h.proper_keys path fields a
  s.nodup (p path all b)

theorem lessItems_of : ∀ {ws vs : List Value}, ws.length = vs.length →
    (∀ (i : Nat) w v, ws[i]? = some w → vs[i]? = some v → Less w v) → LessItems ws vs
  | [], [], _, _ => .nil
  | w :: ws, v :: vs, h, r => .cons (r 0 w v rfl rfl)
      (lessItems_of (by simpa using h) fun i w v a b => r (i + 1) w v (by simpa using a) (by simpa using b))
  | [], _ :: _, h, _ => by simp at h
  | _ :: _, [], h, _ => by simp at h

theorem lessEntries_of : ∀ {ws vs : List (Value × Value)}, ws.length = vs.length →
    (∀ (i : Nat) l w k v, ws[i]? = some (l, w) → vs[i]? = some (k, v) → Less l k ∧ Less w v) → LessEntries ws vs
  | [], [], _, _ => .nil
  | (l, w) :: ws, (k, v) :: vs, h, r => .cons (r 0 l w k v rfl rfl).1 (r 0 l w k v rfl rfl).2
      (lessEntries_of (by simpa using h) fun i l w k v a b => r (i + 1) l w k v (by simpa using a) (by simpa using b))
  | [], _ :: _, h, _ => by simp at h
  | _ :: _, [], h, _ => by simp at h

theorem less_pair (h : Less w (.list [k, v])) : ∃ l x, w = .list [l, x] ∧ Less l k ∧ Less x v := by
  cases h with
  | same => exact ⟨k, v, rfl, .same, .same⟩
  | list h =>
    cases h with | cons a h => cases h with | cons b h => cases h; exact ⟨_, _, rfl, a, b⟩

/-! ## Reading each item, and each field -/

theorem readEach_gets {f : α → Read β} : ∀ {xs ys}, readEach f xs = .gets ys → ys.length = xs.length ∧
    ∀ (i : Nat) x y, xs[i]? = some x → ys[i]? = some y → f x = .gets y
  | [], ys, h => by simp [readEach] at h; subst h; simp
  | x :: xs, ys, h => by
    unfold readEach at h
    split at h <;> try simp at h
    split at h <;> try simp at h
    subst h
    rename_i y hy _ ys' hys
    obtain ⟨hl, hi⟩ := readEach_gets hys
    refine ⟨by simp [hl], fun i a b ha hb => ?_⟩
    cases i with
    | zero => simp at ha hb; subst ha; subst hb; exact hy
    | succ i => exact hi i a b (by simpa using ha) (by simpa using hb)

theorem readEach_refused {f : α → Read β} : ∀ {xs}, readEach f xs = .refused → ∃ x ∈ xs, f x = .refused
  | [], h => by simp [readEach] at h
  | x :: xs, h => by
    unfold readEach at h
    split at h
    · simp at h
    · exact ⟨x, by simp, by assumption⟩
    · split at h
      · simp at h
      · obtain ⟨y, m, e⟩ := readEach_refused (by assumption); exact ⟨y, by simp [m], e⟩
      · simp at h

theorem readEach_running {f : α → Read β} : ∀ {xs}, readEach f xs = .running → ∃ x ∈ xs, f x = .running
  | [], h => by simp [readEach] at h
  | x :: xs, h => by
    unfold readEach at h
    split at h
    · exact ⟨x, by simp, by assumption⟩
    · simp at h
    · split at h
      · obtain ⟨y, m, e⟩ := readEach_running (by assumption); exact ⟨y, by simp [m], e⟩
      · simp at h
      · simp at h

theorem readFields_gets {f : Text → Value → Read (Option Value)} : ∀ {fields out}, readFields f fields = .gets out →
    (∀ k w, (k, w) ∈ out ↔ ∃ u, (k, u) ∈ fields ∧ f k u = .gets (some w)) ∧
    (∀ k u, (k, u) ∈ fields → ∃ r, f k u = .gets r) ∧
    ((∀ k u w, (k, u) ∈ fields → f k u = .gets (some w) → Less w u) → LessFields out fields) ∧
    ((∀ k u, (k, u) ∈ fields → f k u = .gets (some u)) → out = fields)
  | [], out, h => by simp [readFields] at h; subst h; simp; exact .nil
  | (k, u) :: fields, out, h => by
    unfold readFields at h
    split at h <;> try simp at h
    rename_i r hr
    split at h
    · rename_i others w h2
      simp at h; subst h
      obtain ⟨a, b, c, d⟩ := readFields_gets h2
      refine ⟨fun k' w' => ?_, fun k' u' m => ?_, fun l => ?_, fun s => ?_⟩
      · simp only [List.mem_cons, a, Prod.mk.injEq]
        constructor
        · rintro (⟨rfl, rfl⟩ | ⟨u', m, e⟩)
          · exact ⟨u, .inl ⟨rfl, rfl⟩, hr⟩
          · exact ⟨u', .inr m, e⟩
        · rintro ⟨u', ⟨rfl, rfl⟩ | m, e⟩
          · rw [hr] at e; simp at e; exact .inl ⟨rfl, e.symm⟩
          · exact .inr ⟨u', m, e⟩
      · rcases List.mem_cons.mp m with m | m
        · cases m; exact ⟨_, hr⟩
        · exact b _ _ m
      · exact .kept (l k u w (by simp) hr) (c fun k' u' w' m => l k' u' w' (by simp [m]))
      · have := s k u (by simp)
        rw [hr] at this; simp at this; subst this
        rw [d fun k' u' m => s k' u' (by simp [m])]
    · rename_i others h2
      simp at h; subst h
      obtain ⟨a, b, c, d⟩ := readFields_gets h2
      refine ⟨fun k' w' => ?_, fun k' u' m => ?_, fun l => ?_, fun s => ?_⟩
      · simp only [List.mem_cons, a, Prod.mk.injEq]
        constructor
        · rintro ⟨u', m, e⟩; exact ⟨u', .inr m, e⟩
        · rintro ⟨u', ⟨rfl, rfl⟩ | m, e⟩
          · rw [hr] at e; simp at e
          · exact ⟨u', m, e⟩
      · rcases List.mem_cons.mp m with m | m
        · cases m; exact ⟨_, hr⟩
        · exact b _ _ m
      · exact .left (c fun k' u' w' m => l k' u' w' (by simp [m]))
      · have := s k u (by simp)
        rw [hr] at this; simp at this
    · rename_i r _ _ h1 h2
      cases e : readFields f fields with
      | gets others => cases r with
        | none => exact absurd e (h2 _ · rfl)
        | some w => exact absurd e (h1 _ _ · rfl)
      | running => rw [e] at h; simp at h
      | refused => rw [e] at h; simp at h

theorem readFields_stops {f : Text → Value → Read (Option Value)} : ∀ {fields},
    (readFields f fields = .refused → ∃ k u, (k, u) ∈ fields ∧ f k u = .refused) ∧
    (readFields f fields = .running → ∃ k u, (k, u) ∈ fields ∧ f k u = .running)
  | [] => by simp [readFields]
  | (k, u) :: fields => by
    obtain ⟨a, b⟩ := readFields_stops (f := f) (fields := fields)
    unfold readFields
    cases hr : f k u with
    | running => simp; exact ⟨k, u, .inl ⟨rfl, rfl⟩, hr⟩
    | refused => simp; exact ⟨k, u, .inl ⟨rfl, rfl⟩, hr⟩
    | gets r =>
      cases e : readFields f fields with
      | running =>
        obtain ⟨k', u', m, e'⟩ := b e
        simp; exact ⟨k', u', .inr m, e'⟩
      | refused =>
        obtain ⟨k', u', m, e'⟩ := a e
        simp; exact ⟨k', u', .inr m, e'⟩
      | gets others => cases r <;> simp

section
variable {writesNumber : Text → Bool} {table : Table}

/-! ## `accepts()` is `Fits` -/

theorem isConst_iff : isConst c v = true ↔ v = c.value := by
  cases c <;> cases v <;> simp [isConst, Const.value, eq_comm]

theorem looksLike_false (wm : WellMade table) : ∀ fuel T v, looksLike writesNumber table fuel T v = some false →
    ¬ Fits writesNumber table T v := by
  intro fuel
  induction fuel with
  | zero => intro T v h; simp [looksLike] at h
  | succ fuel ih =>
    intro T v h hf
    cases hf with
    | scalar e => simp [looksLike, e] at h
    | const e =>
      simp only [looksLike, e, Option.some.injEq] at h
      rw [isConst_iff.mpr rfl] at h; cases h
    | template e t =>
      simp only [looksLike, e, Option.some.injEq] at h
      rw [isOfTemplate_iff.mpr t] at h; cases h
    | object e a b =>
      simp only [looksLike, e] at h
      split at h
      · simp at h
      · rename_i tags ht
        obtain ⟨⟨k, T⟩, m, hk⟩ := allOf_false h
        have m := ((filterOf_some ht).1 _).mp m |>.1
        exact ih _ _ hk (a k T (mem_lookup (wm.once e) m))
    | list e _ => simp [looksLike, e] at h
    | map e _ => simp [looksLike, e] at h
    | set e _ => simp [looksLike, e] at h
    | union e m f =>
      simp only [looksLike, e] at h
      exact ih _ _ (anyOf_false h _ m) f
    | live e f =>
      simp only [looksLike, e] at h
      exact ih _ _ h f

theorem liveValue_isOf (wm : WellMade table) (e : table n = .live value later) (f : Fits writesNumber table value v) :
    ∃ kind id, v = .opaque kind id := by
  rcases wm.live e with rfl | rfl | ⟨_, rfl⟩ <;> cases f <;> rename_i h <;> cases v <;>
    first | exact ⟨_, _, rfl⟩ | (simp [isOfScalar] at h)

theorem looksLike_key (wm : WellMade table) : ∀ fuel T k b, looksLike writesNumber table fuel T (.string k) = some b →
    (b = true ↔ KeyOf writesNumber table T k) := by
  intro fuel
  induction fuel with
  | zero => intro T k b h; simp [looksLike] at h
  | succ fuel ih =>
    intro T k b h
    cases T with
    | name s =>
      simp only [looksLike, Option.some.injEq] at h
      subst h
      exact ⟨.scalar, fun h => (by cases h; assumption)⟩
    | place n =>
      cases e : table n with
      | const c =>
        simp only [looksLike, e, Option.some.injEq] at h
        subst h
        rw [isConst_iff]
        constructor
        · intro h
          cases c <;> simp [Const.value] at h
          subst h; exact .const e
        · intro h
          cases h with
          | const e' => rw [e] at e'; cases e'; rfl
          | template e' => rw [e] at e'; cases e'
          | union e' => rw [e] at e'; cases e'
      | template start parts last tail =>
        simp only [looksLike, e, Option.some.injEq] at h
        subst h
        rw [isOfTemplate_iff]
        exact ⟨.template e, fun h => (by cases h <;> simp_all)⟩
      | union members =>
        simp only [looksLike, e] at h
        cases b with
        | true =>
          obtain ⟨m, hm, h⟩ := anyOf_true h
          exact ⟨fun _ => .union e hm ((ih _ _ _ h).mp rfl), fun _ => rfl⟩
        | false =>
          refine ⟨fun h => (by cases h), fun hk => ?_⟩
          cases hk with
          | const e' => rw [e] at e'; cases e'
          | template e' => rw [e] at e'; cases e'
          | union e' hm hk =>
            rw [e] at e'; cases e'
            exact (ih _ _ _ (anyOf_false h _ hm)).mpr hk
      | live value later =>
        simp only [looksLike, e] at h
        have none : b = false := by
          cases fuel with
          | zero => simp [looksLike] at h
          | succ fuel => rcases wm.live e with rfl | rfl | ⟨_, rfl⟩ <;> simp [looksLike, isOfScalar] at h <;> exact h
        subst none
        exact ⟨fun h => (by cases h), fun h => (by cases h <;> simp_all)⟩
      | _ =>
        simp only [looksLike, e, Option.some.injEq] at h
        subst h
        exact ⟨fun h => (by cases h), fun h => (by cases h <;> simp_all)⟩

theorem getTypes_some (wm : WellMade table) (h : getTypes writesNumber table fuel types indexes k = some Us) (T : Ref) :
    T ∈ Us ↔ FieldType writesNumber table types indexes k T := by
  unfold getTypes at h
  split at h
  · rename_i U hU
    simp at h; subst h
    simp only [List.mem_singleton]
    constructor
    · rintro rfl; exact .field hU
    · intro h; cases h <;> simp_all
  · rename_i hU
    split at h
    · rename_i hp
      simp at h; subst h
      simp only [List.not_mem_nil, false_iff]
      intro h; cases h with
      | field e => rw [hU] at e; cases e
      | index _ ne _ _ => exact ne hp
    · rename_i hp
      simp only [Option.map_eq_some_iff] at h
      obtain ⟨kept, hk, rfl⟩ := h
      obtain ⟨a, _⟩ := filterOf_some hk
      simp only [List.mem_map, a]
      constructor
      · rintro ⟨⟨key, T'⟩, ⟨m, l⟩, rfl⟩
        exact .index hU hp m ((looksLike_key wm _ _ _ _ l).mp rfl)
      · intro h; cases h with
        | field e => rw [hU] at e; cases e
        | index _ _ m hkey =>
          obtain ⟨b, hb⟩ := (filterOf_some hk).2 _ m
          have : b = true := (looksLike_key wm _ _ _ _ hb).mpr hkey
          subst this
          exact ⟨_, ⟨m, hb⟩, rfl⟩

theorem getTypes_none (h : getTypes writesNumber table fuel types indexes k = none) :
    ∃ key T, (key, T) ∈ indexes ∧ looksLike writesNumber table fuel key (.string k) = none := by
  unfold getTypes at h
  split at h
  · simp at h
  · split at h
    · simp at h
    · simp only [Option.map_eq_none_iff] at h
      obtain ⟨⟨key, T⟩, m, e⟩ := filterOf_none h
      exact ⟨key, T, m, e⟩

theorem accepts_iff (wm : WellMade table) : ∀ fuel T v b, Proper v → accepts writesNumber table fuel T v = some b →
    (b = true ↔ Fits writesNumber table T v) := by
  intro fuel
  induction fuel with
  | zero => intro T v b _ h; simp [accepts] at h
  | succ fuel ih =>
    intro T v b p h
    cases T with
    | name s =>
      simp only [accepts, Option.some.injEq] at h
      subst h
      exact ⟨.scalar, fun h => (by cases h; assumption)⟩
    | place n =>
      cases b with
      | true =>
        refine ⟨fun _ => ?_, fun _ => rfl⟩
        unfold accepts at h
        split at h
        · rename_i e
          simp only [Option.some.injEq] at h
          rw [isConst_iff] at h; subst h; exact .const e
        · rename_i e
          simp only [Option.some.injEq] at h
          exact .template e (isOfTemplate_iff.mp h)
        · rename_i types indexes fields e
          split at h
          · rename_i h1
            rw [allOf_true] at h1 h
            refine .object e (fun k T hk => (ih _ _ _ (proper_getField p k) (h1 _ (lookup_mem hk))).mp rfl) ?_
            intro k u T m ft
            have hu := h _ m
            cases hl : types.lookup k with
            | some T' =>
              have : T = T' := by cases ft <;> simp_all
              subst this
              rw [← getField_of_mem p m]
              exact (ih _ _ _ (proper_getField p k) (h1 _ (lookup_mem hl))).mp rfl
            | none =>
              simp only [hl, Option.isSome_none, Bool.false_eq_true, ite_false] at hu
              split at hu
              · simp at hu
              · rename_i Us hUs
                exact (ih _ _ _ (p.inside (.field m)) (allOf_true.mp hu T ((getTypes_some wm hUs T).mpr ft))).mp rfl
          · rename_i ne; exact absurd h ne
        · rename_i e
          simp only [allOf_true, List.mem_range] at h
          exact .list e fun i hi => (ih _ _ _ (proper_getItem p i) (h i hi)).mp rfl
        · rename_i e
          rw [allOf_true] at h
          refine .map e fun k u m => ?_
          obtain ⟨i, hi⟩ := List.mem_iff_getElem?.mp m
          exact (ih _ _ _ (p.inside (.entry hi)) (h _ m)).mp rfl
        · rename_i e
          rw [allOf_true] at h
          refine .set e fun u m => ?_
          obtain ⟨i, hi⟩ := List.mem_iff_getElem?.mp m
          exact (ih _ _ _ (p.inside (.member hi)) (h _ m)).mp rfl
        · rename_i e
          split at h
          · simp at h
          · rename_i fitting hf
            obtain ⟨m, hm, h⟩ := anyOf_true h
            exact .union e (((filterOf_some hf).1 m).mp hm).1 ((ih _ _ _ p h).mp rfl)
        · rename_i e; exact .live e ((ih _ _ _ p h).mp rfl)
        · simp at h
      | false =>
        refine ⟨fun h => (by cases h), fun hf => ?_⟩
        cases hf with
        | const e =>
          simp only [accepts, e, Option.some.injEq] at h
          rw [isConst_iff.mpr rfl] at h; cases h
        | template e t =>
          simp only [accepts, e, Option.some.injEq] at h
          rw [isOfTemplate_iff.mpr t] at h; cases h
        | @object _ types indexes fields e f1 f2 =>
          simp only [accepts, e] at h
          split at h
          · obtain ⟨⟨k, u⟩, m, h⟩ := allOf_false h
            split at h
            · simp at h
            · rename_i hl
              simp only at h
              split at h
              · simp at h
              · rename_i Us hUs
                obtain ⟨T, hT, h⟩ := allOf_false h
                exact (ih _ _ _ (p.inside (.field m)) h).mpr (f2 _ _ _ m ((getTypes_some wm hUs T).mp hT))
          · obtain ⟨⟨k, T⟩, m, h⟩ := allOf_false h
            exact (ih _ _ _ (proper_getField p k) h).mpr (f1 k T (mem_lookup (wm.once e) m))
        | list e f =>
          simp only [accepts, e] at h
          obtain ⟨i, m, h⟩ := allOf_false h
          exact (ih _ _ _ (proper_getItem p i) h).mpr (f i (List.mem_range.mp m))
        | map e f =>
          simp only [accepts, e] at h
          obtain ⟨⟨k, u⟩, m, h⟩ := allOf_false h
          obtain ⟨i, hi⟩ := List.mem_iff_getElem?.mp m
          exact (ih _ _ _ (p.inside (.entry hi)) h).mpr (f k u m)
        | set e f =>
          simp only [accepts, e] at h
          obtain ⟨u, m, h⟩ := allOf_false h
          obtain ⟨i, hi⟩ := List.mem_iff_getElem?.mp m
          exact (ih _ _ _ (p.inside (.member hi)) h).mpr (f u m)
        | union e m f =>
          simp only [accepts, e] at h
          split at h
          · simp at h
          · rename_i fitting hf
            obtain ⟨b, hb⟩ := (filterOf_some hf).2 _ m
            cases b with
            | true => exact (ih _ _ _ p (anyOf_false h _ (((filterOf_some hf).1 _).mpr ⟨m, hb⟩))).mpr f
            | false => exact absurd f (looksLike_false wm _ _ _ hb)
        | live e f =>
          simp only [accepts, e] at h
          exact (ih _ _ _ p h).mpr f

theorem mem_accepting (wm : WellMade table) (p : Proper v)
    (h : filterOf (accepts writesNumber table fuel · v) Ts = some accepting) (T : Ref) :
    T ∈ accepting ↔ T ∈ Ts ∧ Fits writesNumber table T v := by
  obtain ⟨a, b⟩ := filterOf_some h
  rw [a]
  constructor
  · exact fun ⟨m, e⟩ => ⟨m, (accepts_iff wm _ _ _ _ p e).mp rfl⟩
  · intro ⟨m, f⟩
    obtain ⟨b, e⟩ := b _ m
    have := (accepts_iff wm _ _ _ _ p e).mpr f
    subst this; exact ⟨m, e⟩

section
variable (writesNumber : Text → Bool) (table : Table)

/-- `T` gives a type to the place `path` of `v`. -/
inductive Declares : Ref → Value → List Step → Prop where
  | here : Declares T v []
  | inside : Inside v step u → InsideType writesNumber table T v step U → Declares U u path →
      Declares T v (step :: path)
  | member : table n = .union members → m ∈ members → Fits writesNumber table m v → Declares m v path →
      Declares (.place n) v path

/-- `u`, at `path` of `v`, has the type at the place `n` of the table, which is that of a live value. -/
inductive ChecksLater : Ref → Value → List Step → Value → Nat → Prop where
  | here : table n = .live value later → ChecksLater (.place n) v [] v n
  | inside : Inside v step w → InsideType writesNumber table T v step U → ChecksLater U w path u n →
      ChecksLater T v (step :: path) u n
  | member : table place = .union members → m ∈ members → Fits writesNumber table m v →
      ChecksLater m v path u n → ChecksLater (.place place) v path u n
end

/-- Not a union -/
def Alone (table : Table) (T : Ref) : Prop := ∀ n members, T = .place n → table n ≠ .union members

/-- `ls` are the types in `Ts` that `v` is of, without unions. -/
structure Leaves (writesNumber : Text → Bool) (table : Table) (Ts ls : List Ref) (v : Value) : Prop where
  some : Ts ≠ [] → ls ≠ []
  fits : ∀ l ∈ ls, Fits writesNumber table l v
  alone : ∀ l ∈ ls, Alone table l
  declares : ∀ path, (∃ T ∈ Ts, Declares writesNumber table T v path) ↔ ∃ l ∈ ls, Declares writesNumber table l v path
  up : ∀ w, (∀ l ∈ ls, Fits writesNumber table l w) → ∀ T ∈ Ts, Fits writesNumber table T w
  /-- One of them is enough. -/
  fitsUp : ∀ w, ∀ l ∈ ls, Fits writesNumber table l w → ∃ T ∈ Ts, Fits writesNumber table T w
  declaresUp : ∀ w path, ∀ l ∈ ls, Fits writesNumber table l w → Declares writesNumber table l w path →
    ∃ T ∈ Ts, Declares writesNumber table T w path

/-- What `readAsAllOf()` makes of `v`: `w` is right for `Ts`. -/
structure Good (writesNumber : Text → Bool) (table : Table) (Ts : List Ref) (v w : Value) : Prop where
  less : Less w v
  fits : ∀ T ∈ Ts, Fits writesNumber table T w
  kept : ∀ path, (∃ u, At w path u) ↔ (∃ u, At v path u) ∧ ∃ T ∈ Ts, Declares writesNumber table T v path
  declared : ∀ path u, At w path u → ∃ T ∈ Ts, Declares writesNumber table T w path

/-- Nothing has to be left out of `v`. -/
def Whole (writesNumber : Text → Bool) (table : Table) (drops : Bool) (Ts : List Ref) (v : Value) : Prop :=
  drops = false ∨ ∀ path u, At v path u → ∃ T ∈ Ts, Declares writesNumber table T v path

/-- `Us` are the types that `ls` give to what `s` leads to in `v`. -/
def TypesOf (writesNumber : Text → Bool) (table : Table) (ls : List Ref) (v : Value) (s : Step)
    (Us : List Ref) : Prop :=
  ∀ U, U ∈ Us ↔ ∃ l ∈ ls, InsideType writesNumber table l v s U

/-- `w` is right for what `s` leads to in `v`, which is `u`. -/
def Related (writesNumber : Text → Bool) (table : Table) (ls : List Ref) (v : Value) (s : Step) (u w : Value) : Prop :=
  ∃ Us, Us ≠ [] ∧ TypesOf writesNumber table ls v s Us ∧ Good writesNumber table Us u w

/-- What's proven about `readAsAllOf()` for less fuel -/
def Works (writesNumber : Text → Bool) (table : Table) (drops : Bool) (rd : List Ref → Value → Read Value) : Prop :=
  ∀ Ts v, Proper v → Ts ≠ [] → (∀ T ∈ Ts, Fits writesNumber table T v) →
    (∀ w, rd Ts v = .gets w → Good writesNumber table Ts v w ∧ (Whole writesNumber table drops Ts v → w = v)) ∧
    (rd Ts v = .refused → ¬ Whole writesNumber table true Ts v ∧ drops = false)

/-! ## What's inside a value and inside a type -/

theorem fits_object (f : Fits writesNumber table (.place n) v) (e : table n = .object types indexes) :
    ∃ fields, v = .object fields ∧ (∀ k T, types.lookup k = some T → Fits writesNumber table T (getField fields k)) ∧
      ∀ k v T, (k, v) ∈ fields → FieldType writesNumber table types indexes k T → Fits writesNumber table T v := by
  cases f with
  | object e' a b => rw [e] at e'; cases e'; exact ⟨_, rfl, a, b⟩
  | _ => simp_all

theorem fits_list (f : Fits writesNumber table (.place n) v) (e : table n = .list first rest last) :
    ∃ items, v = .list items ∧ ∀ i, i < countItems items.length first last →
      Fits writesNumber table (itemType first rest last (countItems items.length first last) i) (getItem items i) := by
  cases f with
  | list e' a => rw [e] at e'; cases e'; exact ⟨_, rfl, a⟩
  | _ => simp_all

theorem fits_map (f : Fits writesNumber table (.place n) v) (e : table n = .map item) :
    ∃ entries, v = .map entries ∧ ∀ k u, (k, u) ∈ entries → Fits writesNumber table item (.list [k, u]) := by
  cases f with
  | map e' a => rw [e] at e'; cases e'; exact ⟨_, rfl, a⟩
  | _ => simp_all

theorem fits_set (f : Fits writesNumber table (.place n) v) (e : table n = .set item) :
    ∃ items, v = .set items ∧ ∀ u, u ∈ items → Fits writesNumber table item u := by
  cases f with
  | set e' a => rw [e] at e'; cases e'; exact ⟨_, rfl, a⟩
  | _ => simp_all

theorem insideType_fits (f : Fits writesNumber table l v) (i : Inside v s u)
    (t : InsideType writesNumber table l v s T) : Fits writesNumber table T u := by
  cases t with
  | field e ft =>
    obtain ⟨_, h, _, b⟩ := fits_object f e
    cases h; cases i with | field m => exact b _ _ _ m ft
  | item e =>
    obtain ⟨_, h, a⟩ := fits_list f e
    cases h; cases i with | item m =>
      have := a _ (Nat.lt_of_lt_of_le (List.getElem?_eq_some_iff.mp m).1 (Nat.le_max_left _ _))
      rwa [getItem, m] at this
  | entry e =>
    obtain ⟨_, h, a⟩ := fits_map f e
    cases h; cases i with | entry m => exact a _ _ (List.mem_iff_getElem?.mpr ⟨_, m⟩)
  | member e =>
    obtain ⟨_, h, a⟩ := fits_set f e
    cases h; cases i with | member m => exact a _ (List.mem_iff_getElem?.mpr ⟨_, m⟩)
  | anything => exact .scalar rfl

theorem declares_inside (a : Alone table l) (p : Proper v) (i : Inside v s u)
    (d : Declares writesNumber table l v (s :: path)) :
    ∃ T, InsideType writesNumber table l v s T ∧ Declares writesNumber table T u path := by
  generalize h : s :: path = whole at d
  cases d with
  | here => cases h
  | inside j t d => cases h; cases inside_unique p i j; exact ⟨_, t, d⟩
  | member e => exact absurd e (a _ _ rfl)

theorem anything_declares (h : allowsAnything l = true) (a : At v path u) : Declares writesNumber table l v path := by
  induction a generalizing l with
  | here => exact .here
  | inside i _ ih =>
    cases l with
    | place => simp [allowsAnything] at h
    | name s => exact .inside i (.anything (by simpa [allowsAnything, or_assoc] using h)) (ih rfl)

/-! ## `getAccepting()` -/

theorem leaves_flatMap {f : Ref → Option (List Ref)} (h : flatMapOf f Ts = some ls)
    (each : ∀ T ∈ Ts, ∀ ls, f T = some ls → Leaves writesNumber table [T] ls v) :
    Leaves writesNumber table Ts ls v := by
  obtain ⟨a, b⟩ := flatMapOf_some h
  constructor
  · intro ne
    obtain ⟨T, m⟩ := List.exists_mem_of_ne_nil _ ne
    obtain ⟨zs, e⟩ := b T m
    obtain ⟨l, ml⟩ := List.exists_mem_of_ne_nil _ ((each T m zs e).some (by simp))
    exact List.ne_nil_of_mem ((a l).mpr ⟨T, m, zs, e, ml⟩)
  · intro l ml
    obtain ⟨T, m, zs, e, ml⟩ := (a l).mp ml
    exact (each T m zs e).fits l ml
  · intro l ml
    obtain ⟨T, m, zs, e, ml⟩ := (a l).mp ml
    exact (each T m zs e).alone l ml
  · intro path
    constructor
    · rintro ⟨T, m, d⟩
      obtain ⟨zs, e⟩ := b T m
      obtain ⟨l, ml, d⟩ := ((each T m zs e).declares path).mp ⟨T, by simp, d⟩
      exact ⟨l, (a l).mpr ⟨T, m, zs, e, ml⟩, d⟩
    · rintro ⟨l, ml, d⟩
      obtain ⟨T, m, zs, e, ml⟩ := (a l).mp ml
      obtain ⟨T', m', d⟩ := ((each T m zs e).declares path).mpr ⟨l, ml, d⟩
      cases List.mem_singleton.mp m'
      exact ⟨T, m, d⟩
  · intro w hw T m
    obtain ⟨zs, e⟩ := b T m
    exact (each T m zs e).up w (fun l ml => hw l ((a l).mpr ⟨T, m, zs, e, ml⟩)) T (by simp)
  · intro w l ml f
    obtain ⟨T, m, zs, e, ml⟩ := (a l).mp ml
    obtain ⟨T', m', f⟩ := (each T m zs e).fitsUp w l ml f
    cases List.mem_singleton.mp m'
    exact ⟨T, m, f⟩
  · intro w path l ml f d
    obtain ⟨T, m, zs, e, ml⟩ := (a l).mp ml
    obtain ⟨T', m', d⟩ := (each T m zs e).declaresUp w path l ml f d
    cases List.mem_singleton.mp m'
    exact ⟨T, m, d⟩

theorem leaves_alone (a : Alone table T) (f : Fits writesNumber table T v) : Leaves writesNumber table [T] [T] v := by
  constructor
  · simp
  · simpa using f
  · simpa using a
  · intro path; exact Iff.rfl
  · intro w h; exact h
  · intro w l m f; exact ⟨l, m, f⟩
  · intro w path l m f d; exact ⟨l, m, d⟩

theorem getAccepting_some (wm : WellMade table) (p : Proper v) : ∀ fuel T ls, Fits writesNumber table T v →
    getAccepting writesNumber table fuel T v = some ls → Leaves writesNumber table [T] ls v := by
  intro fuel
  induction fuel with
  | zero => intro T ls _ h; simp [getAccepting] at h
  | succ fuel ih =>
    intro T ls f h
    cases T with
    | name s =>
      simp only [getAccepting, Option.some.injEq] at h; subst h
      exact leaves_alone (by intro n members h; cases h) f
    | place n =>
      simp only [getAccepting] at h
      split at h
      · rename_i members e
        split at h
        · simp at h
        · rename_i accepting ha
          have mem := mem_accepting wm p ha
          have all : Leaves writesNumber table accepting ls v :=
            leaves_flatMap h fun T m ls h => ih T ls ((mem T).mp m).2 h
          have any : accepting ≠ [] := by
            cases f with
            | union e' m f => rw [e] at e'; cases e'; exact List.ne_nil_of_mem ((mem _).mpr ⟨m, f⟩)
            | _ => simp_all
          constructor
          · exact fun _ => all.some any
          · exact all.fits
          · exact all.alone
          · intro path
            rw [← all.declares]
            constructor
            · rintro ⟨T, m, d⟩
              cases List.mem_singleton.mp m
              cases d with
              | here => obtain ⟨T, m⟩ := List.exists_mem_of_ne_nil _ any; exact ⟨T, m, .here⟩
              | inside _ t _ => cases t <;> simp_all
              | member e' m f d => rw [e] at e'; cases e'; exact ⟨_, (mem _).mpr ⟨m, f⟩, d⟩
            · rintro ⟨T, m, d⟩
              exact ⟨_, by simp, .member e ((mem T).mp m).1 ((mem T).mp m).2 d⟩
          · intro w hw T m
            cases List.mem_singleton.mp m
            obtain ⟨T, m⟩ := List.exists_mem_of_ne_nil _ any
            exact .union e ((mem T).mp m).1 (all.up w hw T m)
          · intro w l ml f
            obtain ⟨T, m, f⟩ := all.fitsUp w l ml f
            exact ⟨_, by simp, .union e ((mem T).mp m).1 f⟩
          · intro w path l ml f' d
            have : ∃ T ∈ accepting, Fits writesNumber table T w ∧ Declares writesNumber table T w path := by
              obtain ⟨T, m, zs, e', ml⟩ := ((flatMapOf_some h).1 l).mp ml
              have one := ih T zs ((mem T).mp m).2 e'
              obtain ⟨T', m', d⟩ := one.declaresUp w path l ml f' d
              cases List.mem_singleton.mp m'
              obtain ⟨T', m', f⟩ := one.fitsUp w l ml f'
              cases List.mem_singleton.mp m'
              exact ⟨T, m, f, d⟩
            obtain ⟨T, m, f, d⟩ := this
            exact ⟨_, by simp, .member e ((mem T).mp m).1 f d⟩
      · rename_i ne
        simp only [Option.some.injEq] at h; subst h
        exact leaves_alone (by intro n' members h; cases h; exact ne members) f
/-! ## `readAsAllOf()` -/

theorem good_of_children {ls : List Ref} (alone : ∀ l ∈ ls, Alone table l) (some : ls ≠ []) (p : Proper v)
    (less : Less w v) (fits : ∀ l ∈ ls, Fits writesNumber table l w)
    (down : ∀ s x, Inside w s x → ∃ u, Inside v s u ∧ Related writesNumber table ls v s u x)
    (up : ∀ s u, Inside v s u → (∃ l ∈ ls, ∃ T, InsideType writesNumber table l v s T) →
      ∃ x, Inside w s x ∧ Related writesNumber table ls v s u x)
    (same : ∀ l ∈ ls, ∀ s T, InsideType writesNumber table l v s T → InsideType writesNumber table l w s T) :
    Good writesNumber table ls v w := by
  obtain ⟨l0, m0⟩ := List.exists_mem_of_ne_nil _ some
  refine ⟨less, fits, fun path => ⟨?_, ?_⟩, ?_⟩
  · rintro ⟨x, a⟩
    cases a with
    | here => exact ⟨⟨_, .here⟩, l0, m0, .here⟩
    | inside i a =>
      obtain ⟨u, j, Us, _, types, good⟩ := down _ _ i
      obtain ⟨⟨y, b⟩, T, m, d⟩ := (good.kept _).mp ⟨_, a⟩
      obtain ⟨l, ml, t⟩ := (types T).mp m
      exact ⟨⟨y, .inside j b⟩, l, ml, .inside j t d⟩
  · rintro ⟨⟨x, a⟩, l, m, d⟩
    cases a with
    | here => exact ⟨_, .here⟩
    | inside i a =>
      obtain ⟨T, t, d⟩ := declares_inside (alone l m) p i d
      obtain ⟨y, j, Us, _, types, good⟩ := up _ _ i ⟨l, m, T, t⟩
      obtain ⟨z, b⟩ := (good.kept _).mpr ⟨⟨_, a⟩, T, (types T).mpr ⟨l, m, t⟩, d⟩
      exact ⟨z, .inside j b⟩
  · intro path x a
    cases a with
    | here => exact ⟨l0, m0, .here⟩
    | inside i a =>
      obtain ⟨u, j, Us, _, types, good⟩ := down _ _ i
      obtain ⟨T, m, d⟩ := good.declared _ _ a
      obtain ⟨l, ml, t⟩ := (types T).mp m
      exact ⟨l, ml, .inside i (same l ml _ _ t) d⟩

theorem whole_inside {ls : List Ref} (alone : ∀ l ∈ ls, Alone table l) (p : Proper v) (i : Inside v s u)
    (types : TypesOf writesNumber table ls v s Us) (h : Whole writesNumber table drops ls v) :
    Whole writesNumber table drops Us u ∧ (drops = true → Us ≠ []) := by
  have down : (∀ path u, At v path u → ∃ T ∈ ls, Declares writesNumber table T v path) →
      ∀ path x, At u path x → ∃ T ∈ Us, Declares writesNumber table T u path := fun h path x a => by
    obtain ⟨l, m, d⟩ := h _ _ (.inside i a)
    obtain ⟨T, t, d⟩ := declares_inside (alone l m) p i d
    exact ⟨T, (types T).mpr ⟨l, m, t⟩, d⟩
  rcases h with h | h
  · exact ⟨.inl h, fun h' => by rw [h] at h'; cases h'⟩
  · obtain ⟨T, m, _⟩ := down h _ _ .here
    exact ⟨.inr (down h), fun _ => List.ne_nil_of_mem m⟩

theorem inside_none (h : ∀ s u, ¬ Inside v s u) (a : At v path u) : path = [] := by
  cases a with
  | here => rfl
  | inside i _ => exact absurd i (h _ _)

theorem good_leaf {ls : List Ref} (fits : ∀ l ∈ ls, Fits writesNumber table l v)
    (h : ∀ path u, At v path u → ∃ T ∈ ls, Declares writesNumber table T v path) : Good writesNumber table ls v v :=
  ⟨.same, fits, fun path => ⟨fun ⟨u, a⟩ => ⟨⟨u, a⟩, h path u a⟩, fun ⟨a, _⟩ => a⟩, h⟩

theorem leaf_scalar {s : Scalar} (f : Fits writesNumber table (.name s) v) (i : Inside v st u) :
    allowsAnything (.name s) = true := by
  cases f with | scalar h => cases i <;> cases s <;> simp_all [isOfScalar, allowsAnything]

theorem leaf_object (wm : WellMade table) (f : Fits writesNumber table l (.object fields)) (a : Alone table l)
    (n : allowsAnything l = false) : ∃ n types indexes, l = .place n ∧ table n = .object types indexes := by
  generalize h : Value.object fields = v at f
  cases f with
  | scalar e => subst h; rename_i s; cases s <;> simp_all [isOfScalar, allowsAnything]
  | object e => exact ⟨_, _, _, rfl, e⟩
  | const _ => rename_i c _; cases c <;> cases h
  | live e f => subst h; obtain ⟨_, _, h⟩ := liveValue_isOf wm e f; cases h
  | union e => exact absurd e (a _ _ rfl)
  | _ => cases h

theorem leaf_list (wm : WellMade table) (f : Fits writesNumber table l (.list items)) (a : Alone table l)
    (n : allowsAnything l = false) : ∃ n first rest last, l = .place n ∧ table n = .list first rest last := by
  generalize h : Value.list items = v at f
  cases f with
  | scalar e => subst h; rename_i s; cases s <;> simp_all [isOfScalar, allowsAnything]
  | list e => exact ⟨_, _, _, _, rfl, e⟩
  | const _ => rename_i c _; cases c <;> cases h
  | live e f => subst h; obtain ⟨_, _, h⟩ := liveValue_isOf wm e f; cases h
  | union e => exact absurd e (a _ _ rfl)
  | _ => cases h

theorem leaf_map (wm : WellMade table) (f : Fits writesNumber table l (.map entries)) (a : Alone table l)
    (n : allowsAnything l = false) : ∃ n item, l = .place n ∧ table n = .map item := by
  generalize h : Value.map entries = v at f
  cases f with
  | scalar e => subst h; rename_i s; cases s <;> simp_all [isOfScalar, allowsAnything]
  | map e => exact ⟨_, _, rfl, e⟩
  | const _ => rename_i c _; cases c <;> cases h
  | live e f => subst h; obtain ⟨_, _, h⟩ := liveValue_isOf wm e f; cases h
  | union e => exact absurd e (a _ _ rfl)
  | _ => cases h

theorem leaf_set (wm : WellMade table) (f : Fits writesNumber table l (.set items)) (a : Alone table l)
    (n : allowsAnything l = false) : ∃ n item, l = .place n ∧ table n = .set item := by
  generalize h : Value.set items = v at f
  cases f with
  | scalar e => subst h; rename_i s; cases s <;> simp_all [isOfScalar, allowsAnything]
  | set e => exact ⟨_, _, rfl, e⟩
  | const _ => rename_i c _; cases c <;> cases h
  | live e f => subst h; obtain ⟨_, _, h⟩ := liveValue_isOf wm e f; cases h
  | union e => exact absurd e (a _ _ rfl)
  | _ => cases h

theorem declares_iff : Declares writesNumber table T v path ↔ ∃ U, TypeAt writesNumber table T v path U := by
  constructor
  · intro h
    induction h with
    | here => exact ⟨_, .here⟩
    | inside i t _ ih => obtain ⟨U, h⟩ := ih; exact ⟨U, .inside i t h⟩
    | member e m f _ ih => obtain ⟨U, h⟩ := ih; exact ⟨U, .member e m f h⟩
  · rintro ⟨U, h⟩
    induction h with
    | here => exact .here
    | inside i t _ ih => exact .inside i t ih
    | member e m f _ ih => exact .member e m f ih

theorem checksLater_iff (p : Proper v) : ChecksLater writesNumber table T v path u n ↔
    At v path u ∧ TypeAt writesNumber table T v path (.place n) ∧ IsLive table n := by
  constructor
  · intro h
    induction h with
    | here e => exact ⟨.here, .here, _, _, e⟩
    | inside i t _ ih => obtain ⟨a, h, l⟩ := ih (p.inside i); exact ⟨.inside i a, .inside i t h, l⟩
    | member e m f _ ih => obtain ⟨a, h, l⟩ := ih p; exact ⟨a, .member e m f h, l⟩
  · rintro ⟨a, h, _, _, l⟩
    generalize e : Ref.place n = N at h
    induction h with
    | here => cases a; subst e; exact .here l
    | inside i t _ ih =>
      cases a with | inside j a => cases inside_unique p i j; exact .inside i t (ih (p.inside i) a e)
    | member e' m f _ ih => exact .member e' m f (ih p a e)

/-! ## `foundUndeclared` -/

theorem findOf_some {f : α → Option Bool} : ∀ {xs y}, findOf f xs = some y →
    (∀ x, y = some x → x ∈ xs ∧ f x = some true) ∧ (y = none → ∀ x ∈ xs, f x = some false)
  | [], y, h => by simp [findOf] at h; subst h; simp
  | x :: xs, y, h => by
    unfold findOf at h
    split at h
    · simp at h
    · simp at h; subst h; simp; assumption
    · obtain ⟨a, b⟩ := findOf_some h
      refine ⟨fun z e => ⟨List.mem_cons_of_mem _ (a z e).1, (a z e).2⟩, fun e z m => ?_⟩
      rcases List.mem_cons.mp m with rfl | m
      · assumption
      · exact b e z m

theorem findOf_none {f : α → Option Bool} : ∀ {xs}, findOf f xs = none → ∃ x ∈ xs, f x = none
  | [], h => by simp [findOf] at h
  | x :: xs, h => by
    unfold findOf at h
    split at h
    · exact ⟨x, by simp, by assumption⟩
    · simp at h
    · obtain ⟨y, m, e⟩ := findOf_none h; exact ⟨y, List.mem_cons_of_mem _ m, e⟩

theorem findsUndeclared_false (wm : WellMade table) : ∀ fuel T v, Proper v → Fits writesNumber table T v →
    findsUndeclared writesNumber table fuel T v = some false →
    ∀ path u, At v path u → Declares writesNumber table T v path := by
  intro fuel
  induction fuel with
  | zero => intro T v _ _ h; simp [findsUndeclared] at h
  | succ fuel ih =>
    intro T v p f h path u a
    cases a with
    | here => exact .here
    | @inside _ s w path _ i a =>
      cases id f with
      | scalar _ => exact anything_declares (leaf_scalar f i) (.inside i a)
      | const _ => rename_i c _; cases c <;> cases i
      | template _ _ => cases i
      | live e f => obtain ⟨_, _, rfl⟩ := liveValue_isOf wm e f; cases i
      | @object n types indexes fields e f1 f2 =>
        cases i with | field m =>
          rename_i k
          simp only [findsUndeclared, e] at h
          split at h
          · rename_i h1
            cases hk : types.lookup k with
            | some T =>
              have := anyOf_false h1 _ (lookup_mem hk)
              simp only [getField_of_mem p m] at this
              exact .inside (.field m) (.field e (.field hk))
                (ih T w (p.inside (.field m)) (f2 _ _ _ m (.field hk)) this _ _ a)
            | none =>
              have := anyOf_false h _ m
              simp only [hk, Option.isSome_none, Bool.false_eq_true, ite_false] at this
              split at this
              · simp at this
              · simp at this
              · rename_i Us ne hUs
                obtain ⟨U, mU⟩ := List.exists_mem_of_ne_nil Us ne
                have ft := (getTypes_some wm hUs U).mp mU
                exact .inside (.field m) (.field e ft)
                  (ih U w (p.inside (.field m)) (f2 _ _ _ m ft) (anyOf_false this U mU) _ _ a)
          · rename_i stop; exact absurd h (stop)
      | @list n first rest last items e _ =>
        cases i with | item m =>
          rename_i j
          simp only [findsUndeclared, e] at h
          have lt := (List.getElem?_eq_some_iff.mp m).1
          have := anyOf_false h j (List.mem_range.mpr (Nat.lt_of_lt_of_le lt (Nat.le_max_left _ _)))
          simp only [getItem, m, Option.getD_some] at this
          exact .inside (.item m) (.item e)
            (ih _ w (p.inside (.item m)) (insideType_fits f (.item m) (.item e)) this _ _ a)
      | map e _ =>
        cases i with | entry m =>
          simp only [findsUndeclared, e] at h
          exact .inside (.entry m) (.entry e) (ih _ _ (p.inside (.entry m)) (insideType_fits f (.entry m) (.entry e))
            (anyOf_false h _ (List.mem_iff_getElem?.mpr ⟨_, m⟩)) _ _ a)
      | set e _ =>
        cases i with | member m =>
          simp only [findsUndeclared, e] at h
          exact .inside (.member m) (.member e) (ih _ _ (p.inside (.member m))
            (insideType_fits f (.member m) (.member e))
            (anyOf_false h _ (List.mem_iff_getElem?.mpr ⟨_, m⟩)) _ _ a)
      | @union n members m v e mm fm =>
        simp only [findsUndeclared, e] at h
        split at h
        · simp at h
        · rename_i fitting hf
          split at h
          · simp at h
          · rename_i hn
            obtain ⟨b, hb⟩ := (filterOf_some hf).2 _ mm
            cases b with
            | false => exact absurd fm (looksLike_false wm _ _ _ hb)
            | true =>
              have := (findOf_some hn).2 rfl _ (((filterOf_some hf).1 _).mpr ⟨mm, hb⟩)
              exact absurd ((accepts_iff wm _ _ _ _ p this).mpr fm) (by simp)
          · rename_i m' hm
            obtain ⟨mf, hm⟩ := (findOf_some hm).1 _ rfl
            have fm := (accepts_iff wm _ _ _ _ p hm).mp rfl
            exact .member e (((filterOf_some hf).1 _).mp mf).1 fm (ih _ v p fm h _ _ (.inside i a))

/-- What `readAsAllOf()` knows when it looks inside: `ls` are types of `v`, neither unions nor `any` -/
structure Plain (writesNumber : Text → Bool) (table : Table) (ls : List Ref) (v : Value) : Prop where
  some : ls ≠ []
  fits : ∀ l ∈ ls, Fits writesNumber table l v
  alone : ∀ l ∈ ls, Alone table l
  plain : ∀ l ∈ ls, allowsAnything l = false
  proper : Proper v

/-! ## What's inside lists, objects, maps and sets -/

theorem typesOf_item (wm : WellMade table) (h : Plain writesNumber table ls (.list items)) (i : Nat) :
    TypesOf writesNumber table ls (.list items) (.item i) (ls.flatMap (getItemTypes table items.length i)) := by
  intro U
  simp only [List.mem_flatMap]
  refine exists_congr fun l => and_congr_right fun m => ?_
  obtain ⟨n, first, rest, last, rfl, e⟩ := leaf_list wm (h.fits l m) (h.alone l m) (h.plain l m)
  simp only [getItemTypes, e, List.mem_singleton]
  exact ⟨fun h => h ▸ .item e, fun h => by cases h with | item e' => rw [e] at e'; cases e'; rfl⟩

theorem typesOf_entry (wm : WellMade table) (h : Plain writesNumber table ls (.map entries)) (i : Nat) :
    TypesOf writesNumber table ls (.map entries) (.item i) (ls.flatMap (getEntryTypes table)) := by
  intro U
  simp only [List.mem_flatMap]
  refine exists_congr fun l => and_congr_right fun m => ?_
  obtain ⟨n, item, rfl, e⟩ := leaf_map wm (h.fits l m) (h.alone l m) (h.plain l m)
  simp only [getEntryTypes, e, List.mem_singleton]
  exact ⟨fun h => h ▸ .entry e, fun h => by cases h with | entry e' => rw [e] at e'; cases e'; rfl⟩

theorem typesOf_member (wm : WellMade table) (h : Plain writesNumber table ls (.set items)) (i : Nat) :
    TypesOf writesNumber table ls (.set items) (.item i) (ls.flatMap (getEntryTypes table)) := by
  intro U
  simp only [List.mem_flatMap]
  refine exists_congr fun l => and_congr_right fun m => ?_
  obtain ⟨n, item, rfl, e⟩ := leaf_set wm (h.fits l m) (h.alone l m) (h.plain l m)
  simp only [getEntryTypes, e, List.mem_singleton]
  exact ⟨fun h => h ▸ .member e, fun h => by cases h with | member e' => rw [e] at e'; cases e'; rfl⟩

theorem typesOf_field (wm : WellMade table) (h : Plain writesNumber table ls (.object fields))
    (e : flatMapOf (getFieldTypes writesNumber table fuel k) ls = some Us) :
    TypesOf writesNumber table ls (.object fields) (.field k) Us := by
  intro U
  rw [(flatMapOf_some e).1]
  refine exists_congr fun l => and_congr_right fun m => ?_
  obtain ⟨n, types, indexes, rfl, e'⟩ := leaf_object wm (h.fits l m) (h.alone l m) (h.plain l m)
  simp only [getFieldTypes, e']
  constructor
  · rintro ⟨zs, h, m⟩; exact .field e' ((getTypes_some wm h U).mp m)
  · intro t
    cases t with | field e'' ft =>
      rw [e'] at e''; cases e''
      obtain ⟨zs, h⟩ := (flatMapOf_some e).2 _ m
      simp only [getFieldTypes, e'] at h
      exact ⟨zs, h, (getTypes_some wm h U).mpr ft⟩

/-- The types of an item, an entry, or a field that has one, accept it. -/
theorem fits_inside (h : Plain writesNumber table ls v) (types : TypesOf writesNumber table ls v s Us)
    (i : Inside v s u) : ∀ U ∈ Us, Fits writesNumber table U u := fun U m => by
  obtain ⟨l, ml, t⟩ := (types U).mp m
  exact insideType_fits (h.fits l ml) i t

theorem some_item (h : Plain writesNumber table ls v) (types : TypesOf writesNumber table ls v s Us)
    (t : ∀ l ∈ ls, ∃ U, InsideType writesNumber table l v s U) : Us ≠ [] := by
  obtain ⟨l, m⟩ := List.exists_mem_of_ne_nil _ h.some
  obtain ⟨U, t⟩ := t l m
  exact List.ne_nil_of_mem ((types U).mpr ⟨l, m, t⟩)

/-- One child, read right -/
theorem child_works (h : Plain writesNumber table ls v) (works : Works writesNumber table drops rd)
    (types : TypesOf writesNumber table ls v s Us) (some : Us ≠ []) (i : Inside v s u) :
    (∀ w, rd Us u = .gets w → Related writesNumber table ls v s u w ∧ (Whole writesNumber table drops ls v → w = u)) ∧
    (rd Us u = .refused → ¬ Whole writesNumber table true ls v ∧ drops = false) := by
  obtain ⟨a, b⟩ := works Us u (h.proper.inside i) some (fits_inside h types i)
  refine ⟨fun w e => ⟨⟨Us, some, types, (a w e).1⟩, fun hw => (a w e).2 (whole_inside h.alone h.proper i types hw).1⟩,
    fun e => ⟨fun hw => (b e).1 (whole_inside h.alone h.proper i types hw).1, (b e).2⟩⟩

theorem read_list (wm : WellMade table) (works : Works writesNumber table drops rd)
    (h : Plain writesNumber table ls (.list items)) :
    (∀ out, readEach (fun (u, i) => rd (ls.flatMap (getItemTypes table items.length i)) u) items.zipIdx = .gets out →
      Good writesNumber table ls (.list items) (.list out) ∧
        (Whole writesNumber table drops ls (.list items) → Value.list out = .list items)) ∧
    (readEach (fun (u, i) => rd (ls.flatMap (getItemTypes table items.length i)) u) items.zipIdx = .refused →
      ¬ Whole writesNumber table true ls (.list items) ∧ drops = false) := by
  have entry : ∀ l ∈ ls, ∃ n first rest last, l = .place n ∧ table n = .list first rest last := fun l m =>
    leaf_list wm (h.fits l m) (h.alone l m) (h.plain l m)
  have some (i : Nat) : ls.flatMap (getItemTypes table items.length i) ≠ [] := some_item h (typesOf_item wm h i)
    fun l m => by obtain ⟨n, _, _, _, rfl, e⟩ := entry l m; exact ⟨_, .item e⟩
  have child (i : Nat) (u : Value) (m : items[i]? = Option.some u) :=
    child_works h works (typesOf_item wm h i) (some i) (.item m)
  constructor
  · intro out e
    obtain ⟨len, each⟩ := readEach_gets e
    have len : out.length = items.length := by simpa using len
    have each (i : Nat) (u x : Value) (a : items[i]? = Option.some u) (b : out[i]? = Option.some x) :=
      (child i u a).1 x (each i (u, i) x (by simp [List.getElem?_zipIdx, a]) b)
    have up (i : Nat) (u : Value) (a : items[i]? = Option.some u) : ∃ x, out[i]? = Option.some x := by
      have := (List.getElem?_eq_some_iff.mp a).1
      exact ⟨out[i]'(by omega), List.getElem?_eq_getElem _⟩
    have down (i : Nat) (x : Value) (a : out[i]? = Option.some x) : ∃ u, items[i]? = Option.some u := by
      have := (List.getElem?_eq_some_iff.mp a).1
      exact ⟨items[i]'(by omega), List.getElem?_eq_getElem _⟩
    refine ⟨good_of_children h.alone h.some h.proper ?_ ?_ ?_ ?_ ?_, fun hw => ?_⟩
    · refine .list (lessItems_of len fun i w u a b => ?_)
      obtain ⟨Us, _, _, good⟩ := (each i u w b a).1
      exact good.less
    · intro l m
      obtain ⟨n, first, rest, last, rfl, e⟩ := entry l m
      obtain ⟨_, eq, f⟩ := fits_list (h.fits _ m) e
      cases eq
      refine .list e fun i hi => ?_
      rw [len] at hi ⊢
      cases b : out[i]? with
      | none =>
        have a : items[i]? = none := by rw [List.getElem?_eq_none_iff] at b ⊢; omega
        have := f i hi
        rwa [getItem, a, ← b] at this
      | some x =>
        obtain ⟨u, a⟩ := down i x b
        obtain ⟨Us, _, types, good⟩ := (each i u x a b).1
        rw [getItem, b]
        exact good.fits _ ((types _).mpr ⟨_, m, .item e⟩)
    · intro s x i
      cases i with | item b =>
        obtain ⟨u, a⟩ := down _ x b
        exact ⟨u, .item a, (each _ u x a b).1⟩
    · intro s u i _
      cases i with | item a =>
        obtain ⟨x, b⟩ := up _ u a
        exact ⟨x, .item b, (each _ u x a b).1⟩
    · intro l m s T t
      cases t with
      | item e =>
        rename_i i
        have := InsideType.item (writesNumber := writesNumber) (items := out) (i := i) e
        rw [len] at this; exact this
      | anything e => exact .anything e
    · congr 1
      refine List.ext_getElem? fun i => ?_
      cases b : out[i]? with
      | none => rw [List.getElem?_eq_none_iff] at b; exact (List.getElem?_eq_none_iff.mpr (by omega)).symm
      | some x => obtain ⟨u, a⟩ := down i x b; rw [a, (each i u x a b).2 hw]
  · intro e
    obtain ⟨⟨u, i⟩, m, e⟩ := readEach_refused e
    exact (child i u (List.mem_zipIdx_iff_getElem?.mp m)).2 e

theorem read_set (wm : WellMade table) (works : Works writesNumber table drops rd)
    (h : Plain writesNumber table ls (.set items)) :
    (∀ out, readEach (rd (ls.flatMap (getEntryTypes table))) items = .gets out →
      Good writesNumber table ls (.set items) (.set out) ∧
        (Whole writesNumber table drops ls (.set items) → Value.set out = .set items)) ∧
    (readEach (rd (ls.flatMap (getEntryTypes table))) items = .refused →
      ¬ Whole writesNumber table true ls (.set items) ∧ drops = false) := by
  have entry : ∀ l ∈ ls, ∃ n item, l = .place n ∧ table n = .set item := fun l m =>
    leaf_set wm (h.fits l m) (h.alone l m) (h.plain l m)
  have some : ls.flatMap (getEntryTypes table) ≠ [] := some_item h (typesOf_member wm h 0)
    fun l m => by obtain ⟨n, _, rfl, e⟩ := entry l m; exact ⟨_, .member e⟩
  have child (i : Nat) (u : Value) (m : items[i]? = Option.some u) :=
    child_works h works (typesOf_member wm h i) some (.member m)
  constructor
  · intro out e
    obtain ⟨len, each⟩ := readEach_gets e
    have each (i : Nat) (u x : Value) (a : items[i]? = Option.some u) (b : out[i]? = Option.some x) :=
      (child i u a).1 x (each i u x a b)
    have up (i : Nat) (u : Value) (a : items[i]? = Option.some u) : ∃ x, out[i]? = Option.some x := by
      have := (List.getElem?_eq_some_iff.mp a).1
      exact ⟨out[i]'(by omega), List.getElem?_eq_getElem _⟩
    have down (i : Nat) (x : Value) (a : out[i]? = Option.some x) : ∃ u, items[i]? = Option.some u := by
      have := (List.getElem?_eq_some_iff.mp a).1
      exact ⟨items[i]'(by omega), List.getElem?_eq_getElem _⟩
    refine ⟨good_of_children h.alone h.some h.proper ?_ ?_ ?_ ?_ ?_, fun hw => ?_⟩
    · refine .set (lessItems_of len fun i w u a b => ?_)
      obtain ⟨Us, _, _, good⟩ := (each i u w b a).1
      exact good.less
    · intro l m
      obtain ⟨n, item, rfl, e⟩ := entry l m
      refine .set e fun x mx => ?_
      obtain ⟨i, b⟩ := List.mem_iff_getElem?.mp mx
      obtain ⟨u, a⟩ := down i x b
      obtain ⟨Us, _, types, good⟩ := (each i u x a b).1
      exact good.fits _ ((types _).mpr ⟨_, m, .member e⟩)
    · intro s x i
      cases i with | member b =>
        obtain ⟨u, a⟩ := down _ x b
        exact ⟨u, .member a, (each _ u x a b).1⟩
    · intro s u i _
      cases i with | member a =>
        obtain ⟨x, b⟩ := up _ u a
        exact ⟨x, .member b, (each _ u x a b).1⟩
    · intro l m s T t
      cases t with
      | member e => exact .member e
      | anything e => exact .anything e
    · congr 1
      refine List.ext_getElem? fun i => ?_
      cases b : out[i]? with
      | none => rw [List.getElem?_eq_none_iff] at b; exact (List.getElem?_eq_none_iff.mpr (by omega)).symm
      | some x => obtain ⟨u, a⟩ := down i x b; rw [a, (each i u x a b).2 hw]
  · intro e
    obtain ⟨u, m, e⟩ := readEach_refused e
    obtain ⟨i, m⟩ := List.mem_iff_getElem?.mp m
    exact (child i u m).2 e

theorem read_map (wm : WellMade table) (works : Works writesNumber table drops rd)
    (h : Plain writesNumber table ls (.map entries)) :
    (∀ out, readEach (fun (k, u) => rd (ls.flatMap (getEntryTypes table)) (.list [k, u])) entries = .gets out →
      Good writesNumber table ls (.map entries) (.map (out.map toEntry)) ∧
        (Whole writesNumber table drops ls (.map entries) → Value.map (out.map toEntry) = .map entries)) ∧
    (readEach (fun (k, u) => rd (ls.flatMap (getEntryTypes table)) (.list [k, u])) entries = .refused →
      ¬ Whole writesNumber table true ls (.map entries) ∧ drops = false) := by
  have entry : ∀ l ∈ ls, ∃ n item, l = .place n ∧ table n = .map item := fun l m =>
    leaf_map wm (h.fits l m) (h.alone l m) (h.plain l m)
  have some : ls.flatMap (getEntryTypes table) ≠ [] := some_item h (typesOf_entry wm h 0)
    fun l m => by obtain ⟨n, _, rfl, e⟩ := entry l m; exact ⟨_, .entry e⟩
  have child (i : Nat) (k u : Value) (m : entries[i]? = Option.some (k, u)) :=
    child_works h works (typesOf_entry wm h i) some (.entry m)
  constructor
  · intro xs e
    obtain ⟨len, each⟩ := readEach_gets e
    have each (i : Nat) (k u l x : Value) (a : entries[i]? = Option.some (k, u))
        (b : (xs.map toEntry)[i]? = Option.some (l, x)) :
        Related writesNumber table ls (.map entries) (.item i) (.list [k, u]) (.list [l, x]) ∧ Less l k ∧ Less x u ∧
          (Whole writesNumber table drops ls (.map entries) → Value.list [l, x] = .list [k, u]) := by
      simp only [List.getElem?_map, Option.map_eq_some_iff] at b
      obtain ⟨y, b, e⟩ := b
      obtain ⟨r, w⟩ := (child i k u a).1 y (each i (k, u) y a b)
      obtain ⟨Us, _, _, good⟩ := id r
      obtain ⟨l', x', rfl, a, b⟩ := less_pair good.less
      cases e
      exact ⟨r, a, b, w⟩
    have len : (xs.map toEntry).length = entries.length := by simpa using len
    generalize xs.map toEntry = out at each len ⊢
    have up (i : Nat) (u : Value × Value) (a : entries[i]? = Option.some u) : ∃ x, out[i]? = Option.some x := by
      have := (List.getElem?_eq_some_iff.mp a).1
      exact ⟨out[i]'(by omega), List.getElem?_eq_getElem _⟩
    have down (i : Nat) (x : Value × Value) (a : out[i]? = Option.some x) : ∃ u, entries[i]? = Option.some u := by
      have := (List.getElem?_eq_some_iff.mp a).1
      exact ⟨entries[i]'(by omega), List.getElem?_eq_getElem _⟩
    refine ⟨good_of_children h.alone h.some h.proper ?_ ?_ ?_ ?_ ?_, fun hw => ?_⟩
    · refine .map (lessEntries_of len fun i l w k u a b => ?_)
      exact ⟨(each i k u l w b a).2.1, (each i k u l w b a).2.2.1⟩
    · intro l m
      obtain ⟨n, item, rfl, e⟩ := entry l m
      refine .map e fun k x mx => ?_
      obtain ⟨i, b⟩ := List.mem_iff_getElem?.mp mx
      obtain ⟨⟨k', u⟩, a⟩ := down i _ b
      obtain ⟨Us, _, types, good⟩ := (each i k' u k x a b).1
      exact good.fits _ ((types _).mpr ⟨_, m, .entry e⟩)
    · intro s x i
      cases i with | entry b =>
        obtain ⟨⟨k, u⟩, a⟩ := down _ _ b
        exact ⟨_, .entry a, (each _ k u _ _ a b).1⟩
    · intro s u i _
      cases i with | entry a =>
        obtain ⟨⟨l, x⟩, b⟩ := up _ _ a
        exact ⟨_, .entry b, (each _ _ _ l x a b).1⟩
    · intro l m s T t
      cases t with
      | entry e => exact .entry e
      | anything e => exact .anything e
    · congr 1
      refine List.ext_getElem? fun i => ?_
      cases b : out[i]? with
      | none => rw [List.getElem?_eq_none_iff] at b; exact (List.getElem?_eq_none_iff.mpr (by omega)).symm
      | some x =>
        obtain ⟨⟨k, u⟩, a⟩ := down i x b
        have := (each i k u x.1 x.2 a b).2.2.2 hw
        simp only [Value.list.injEq, List.cons.injEq, and_true] at this
        rw [a, ← this.1, ← this.2]
  · intro e
    obtain ⟨⟨k, u⟩, m, e⟩ := readEach_refused e
    obtain ⟨i, m⟩ := List.mem_iff_getElem?.mp m
    exact (child i k u m).2 e

theorem readField_stops (e : readField writesNumber table drops rd fuel ls k u ≠ .running) :
    ∃ Us, flatMapOf (getFieldTypes writesNumber table fuel k) ls = some Us ∧
      ((Us = [] ∧ readField writesNumber table drops rd fuel ls k u = if drops then .gets none else .refused) ∨
      (Us ≠ [] ∧ ((rd Us u = .refused ∧ readField writesNumber table drops rd fuel ls k u = .refused) ∨
        ∃ w, rd Us u = .gets w ∧ readField writesNumber table drops rd fuel ls k u = .gets (some w)))) := by
  unfold readField at e ⊢
  cases h : flatMapOf (getFieldTypes writesNumber table fuel k) ls with
  | none => simp [h] at e
  | some Us =>
    cases Us with
    | nil => exact ⟨[], rfl, .inl ⟨rfl, rfl⟩⟩
    | cons U Us =>
      refine ⟨U :: Us, rfl, .inr ⟨by simp, ?_⟩⟩
      simp only [h] at e ⊢
      cases h : rd (U :: Us) u with
      | running => simp [h] at e
      | refused => exact .inl ⟨rfl, rfl⟩
      | gets w => exact .inr ⟨w, rfl, rfl⟩

theorem read_object (wm : WellMade table) (works : Works writesNumber table drops rd)
    (h : Plain writesNumber table ls (.object fields)) :
    (∀ out, readFields (readField writesNumber table drops rd fuel ls) fields = .gets out →
      Good writesNumber table ls (.object fields) (.object out) ∧
        (Whole writesNumber table drops ls (.object fields) → Value.object out = .object fields)) ∧
    (readFields (readField writesNumber table drops rd fuel ls) fields = .refused →
      ¬ Whole writesNumber table true ls (.object fields) ∧ drops = false) := by
  constructor
  · intro out e
    obtain ⟨mem, all, less, same⟩ := readFields_gets e
    have each (k : Text) (u w : Value) (m : (k, u) ∈ fields)
        (e : readField writesNumber table drops rd fuel ls k u = .gets (some w)) :
        Related writesNumber table ls (.object fields) (.field k) u w ∧
          (Whole writesNumber table drops ls (.object fields) → w = u) := by
      obtain ⟨Us, t, ⟨_, r⟩ | ⟨ne, ⟨_, r⟩ | ⟨w', r, r'⟩⟩⟩ := readField_stops (by rw [e]; simp)
      · rw [e] at r; split at r <;> cases r
      · rw [e] at r; cases r
      · rw [e] at r'; cases r'
        exact (child_works h works (typesOf_field wm h t) ne (.field m)).1 w r
    have up (k : Text) (u : Value) (m : (k, u) ∈ fields)
        (t : ∃ l ∈ ls, ∃ T, InsideType writesNumber table l (.object fields) (.field k) T) :
        ∃ w, readField writesNumber table drops rd fuel ls k u = .gets (some w) := by
      obtain ⟨r, e⟩ := all k u m
      obtain ⟨Us, t', ⟨empty, _⟩ | ⟨_, ⟨_, r⟩ | ⟨w, _, r⟩⟩⟩ := readField_stops (by rw [e]; simp)
      · obtain ⟨l, m, T, t⟩ := t
        have := (typesOf_field wm h t' T).mpr ⟨l, m, t⟩
        rw [empty] at this; cases this
      · rw [e] at r; cases r
      · exact ⟨w, r⟩
    refine ⟨good_of_children h.alone h.some h.proper ?_ ?_ ?_ ?_ ?_, fun hw => ?_⟩
    · refine .object (less fun k u w m e => ?_)
      obtain ⟨_, _, _, good⟩ := (each k u w m e).1
      exact good.less
    · intro l m
      obtain ⟨n, types, indexes, rfl, e⟩ := leaf_object wm (h.fits l m) (h.alone l m) (h.plain l m)
      have fits (k : Text) (w : Value) (mw : (k, w) ∈ out) (T : Ref)
          (ft : FieldType writesNumber table types indexes k T) : Fits writesNumber table T w := by
        obtain ⟨u, mu, r⟩ := (mem k w).mp mw
        obtain ⟨_, _, types, good⟩ := (each k u w mu r).1
        exact good.fits T ((types T).mpr ⟨_, m, .field e ft⟩)
      refine .object e (fun k T hk => ?_) (fun k w T mw ft => fits k w mw T ft)
      rcases getField_or out k with mw | ⟨none, eq⟩
      · exact fits k _ mw T (.field hk)
      · rw [eq]
        obtain ⟨_, eq', f, _⟩ := fits_object (h.fits _ m) e
        cases eq'
        rcases getField_or fields k with mu | ⟨_, eq⟩
        · obtain ⟨w, r⟩ := up k _ mu ⟨_, m, T, .field e (.field hk)⟩
          exact absurd ((mem k w).mpr ⟨_, mu, r⟩) (none w)
        · rw [← eq]; exact f k T hk
    · intro s x i
      cases i with | field mw =>
        obtain ⟨u, mu, r⟩ := (mem _ x).mp mw
        exact ⟨u, .field mu, (each _ u x mu r).1⟩
    · intro s u i t
      cases i with | field mu =>
        obtain ⟨w, r⟩ := up _ u mu t
        exact ⟨w, .field ((mem _ w).mpr ⟨u, mu, r⟩), (each _ u w mu r).1⟩
    · intro l m s T t
      cases t with
      | field e ft => exact .field e ft
      | anything e => exact .anything e
    · rw [same fun k u mu => ?_]
      have t : ∃ l ∈ ls, ∃ T, InsideType writesNumber table l (.object fields) (.field k) T := by
        obtain ⟨r, e⟩ := all k u mu
        obtain ⟨Us, t', c⟩ := readField_stops (by rw [e]; simp)
        have hw := whole_inside h.alone h.proper (.field mu) (typesOf_field wm h t') hw
        have ne : Us ≠ [] := by
          rcases c with ⟨empty, r⟩ | ⟨ne, _⟩
          · cases drops with
            | true => exact hw.2 rfl
            | false => rw [e] at r; cases r
          · exact ne
        obtain ⟨T, m⟩ := List.exists_mem_of_ne_nil _ ne
        obtain ⟨l, ml, t⟩ := (typesOf_field wm h t' T).mp m
        exact ⟨l, ml, T, t⟩
      obtain ⟨w, r⟩ := up k u mu t
      rw [r, (each k u w mu r).2 hw]
  · intro e
    obtain ⟨k, u, m, e⟩ := readFields_stops.1 e
    obtain ⟨Us, t, ⟨empty, r⟩ | ⟨ne, ⟨r, _⟩ | ⟨w, _, r⟩⟩⟩ := readField_stops (by rw [e]; simp)
    · refine ⟨fun hw => ?_, ?_⟩
      · exact (whole_inside h.alone h.proper (.field m) (typesOf_field wm h t) hw).2 rfl empty
      · cases drops with
        | true => rw [e] at r; cases r
        | false => rfl
    · exact (child_works h works (typesOf_field wm h t) ne (.field m)).2 r
    · rw [e] at r; cases r

theorem works_all (wm : WellMade table) (drops : Bool) :
    ∀ fuel, Works writesNumber table drops (readAsAllOf writesNumber table drops fuel) := by
  intro fuel
  induction fuel with
  | zero => intro Ts v _ _ _; simp [readAsAllOf]
  | succ fuel ih =>
    intro Ts v p some fits
    unfold readAsAllOf
    cases h : flatMapOf (getAccepting writesNumber table fuel · v) Ts with
    | none => simp
    | some ls =>
      have lv : Leaves writesNumber table Ts ls v :=
        leaves_flatMap h fun T m ls h => getAccepting_some wm p fuel T ls (fits T m) h
      have whole (d : Bool) : Whole writesNumber table d Ts v ↔ Whole writesNumber table d ls v := by
        unfold Whole; simp only [lv.declares]
      have good (w : Value) (g : Good writesNumber table ls v w) : Good writesNumber table Ts v w := by
        refine ⟨g.less, lv.up w g.fits, fun path => ?_, fun path u a => ?_⟩
        · rw [lv.declares]; exact g.kept path
        · obtain ⟨l, m, d⟩ := g.declared path u a
          exact lv.declaresUp w path l m (g.fits l m) d
      suffices goal : ∀ r : Read Value,
          ((∀ w, r = .gets w → Good writesNumber table ls v w ∧ (Whole writesNumber table drops ls v → w = v)) ∧
            (r = .refused → ¬ Whole writesNumber table true ls v ∧ drops = false)) →
          (∀ w, r = .gets w → Good writesNumber table Ts v w ∧ (Whole writesNumber table drops Ts v → w = v)) ∧
            (r = .refused → ¬ Whole writesNumber table true Ts v ∧ drops = false) by
        apply goal
        have itself (d : ∀ path u, At v path u → ∃ T ∈ ls, Declares writesNumber table T v path) :
            (∀ w, Read.gets v = .gets w →
                Good writesNumber table ls v w ∧ (Whole writesNumber table drops ls v → w = v)) ∧
              (Read.gets v = .refused → ¬ Whole writesNumber table true ls v ∧ drops = false) :=
          ⟨fun w e => by cases e; exact ⟨good_leaf lv.fits d, fun _ => rfl⟩, fun e => by cases e⟩
        by_cases any : ls.any allowsAnything = true
        · simp only [any, ite_true]
          obtain ⟨l, m, any⟩ := List.any_eq_true.mp any
          exact itself fun path u a => ⟨l, m, anything_declares any a⟩
        · simp only [any]
          have plain : Plain writesNumber table ls v :=
            ⟨lv.some some, lv.fits, lv.alone, by simpa using any, p⟩
          have leaf (none : ∀ s u, ¬ Inside v s u) := itself fun path u a => by
            obtain ⟨l, m⟩ := List.exists_mem_of_ne_nil _ plain.some
            exact ⟨l, m, inside_none none a ▸ .here⟩
          cases v with
          | object fields =>
            obtain ⟨a, b⟩ := read_object (fuel := fuel) wm ih plain
            simp only [Bool.false_eq_true, ite_false]
            cases e : readFields (readField writesNumber table drops
                (readAsAllOf writesNumber table drops fuel) fuel ls) fields with
            | running => simp
            | refused => exact ⟨fun w e => (by cases e), fun _ => b e⟩
            | gets out => exact ⟨fun w e' => (by cases e'; exact a out e), fun e => by cases e⟩
          | list items =>
            obtain ⟨a, b⟩ := read_list wm ih plain
            simp only [Bool.false_eq_true, ite_false]
            generalize readEach _ _ = r at a b ⊢
            cases r with
            | running => simp
            | refused => exact ⟨fun w e => (by cases e), fun _ => b rfl⟩
            | gets out => exact ⟨fun w e' => (by cases e'; exact a out rfl), fun e => by cases e⟩
          | map entries =>
            obtain ⟨a, b⟩ := read_map wm ih plain
            simp only [Bool.false_eq_true, ite_false]
            generalize readEach _ _ = r at a b ⊢
            cases r with
            | running => simp
            | refused => exact ⟨fun w e => (by cases e), fun _ => b rfl⟩
            | gets out => exact ⟨fun w e' => (by cases e'; exact a out rfl), fun e => by cases e⟩
          | set items =>
            obtain ⟨a, b⟩ := read_set wm ih plain
            simp only [Bool.false_eq_true, ite_false]
            generalize readEach _ _ = r at a b ⊢
            cases r with
            | running => simp
            | refused => exact ⟨fun w e => (by cases e), fun _ => b rfl⟩
            | gets out => exact ⟨fun w e' => (by cases e'; exact a out rfl), fun e => by cases e⟩
          | _ => exact leaf fun s u i => by cases i
      intro r ⟨a, b⟩
      refine ⟨fun w e => ⟨good w (a w e).1, fun hw => (a w e).2 ((whole _).mp hw)⟩, fun e => ⟨fun hw => ?_, (b e).2⟩⟩
      exact (b e).1 ((whole _).mp hw)

theorem readAsOneOf_spec (wm : WellMade table) (p : Proper v) :
    (∀ w, readAsOneOf writesNumber table drops fuel Ts v = .gets w → ∃ A, A ≠ [] ∧
      (∀ T, T ∈ A ↔ T ∈ Ts ∧ Fits writesNumber table T v) ∧ Good writesNumber table A v w ∧
      (Whole writesNumber table drops A v → w = v)) ∧
    (readAsOneOf writesNumber table drops fuel Ts v = .refused → (∀ T ∈ Ts, ¬ Fits writesNumber table T v) ∨
      ∃ A, (∀ T, T ∈ A ↔ T ∈ Ts ∧ Fits writesNumber table T v) ∧ ¬ Whole writesNumber table true A v ∧
        drops = false) := by
  unfold readAsOneOf
  cases h : filterOf (accepts writesNumber table fuel · v) Ts with
  | none => simp
  | some A =>
    have mem := mem_accepting wm p h
    cases A with
    | nil => exact ⟨fun w e => (by cases e), fun _ => .inl fun T m f => by have := (mem T).mpr ⟨m, f⟩; cases this⟩
    | cons T A =>
      have fits : ∀ U ∈ T :: A, Fits writesNumber table U v := fun U m => ((mem U).mp m).2
      simp only
      cases h : findsUndeclared writesNumber table fuel T v with
      | none => simp
      | some found =>
        cases found with
        | false =>
          have all := findsUndeclared_false wm fuel T v p (fits T (by simp)) h
          refine ⟨fun w e => ?_, fun e => by cases e⟩
          cases e
          exact ⟨T :: A, by simp, mem, good_leaf fits (fun path u a => ⟨T, by simp, all path u a⟩), fun _ => rfl⟩
        | true =>
          obtain ⟨a, b⟩ := works_all (writesNumber := writesNumber) wm drops fuel (T :: A) v p (by simp) fits
          exact ⟨fun w e => ⟨T :: A, by simp, mem, a w e⟩, fun e => .inr ⟨T :: A, mem, b e⟩⟩

theorem exact : Exact := by
  intro writesNumber table fuel T v wm p
  obtain ⟨a, b⟩ := readAsOneOf_spec (writesNumber := writesNumber) (drops := false) (fuel := fuel) (Ts := [T]) wm p
  constructor
  · intro w e
    obtain ⟨A, _, mem, good, same⟩ := a w e
    cases same (.inl rfl)
    obtain ⟨T', m⟩ := List.exists_mem_of_ne_nil A (by assumption)
    have h := (mem T').mp m
    cases List.mem_singleton.mp h.1
    refine ⟨rfl, h.2, fun path u at_ => declares_iff.mp ?_⟩
    obtain ⟨T', m, d⟩ := good.declared path u at_
    cases List.mem_singleton.mp ((mem T').mp m).1
    exact d
  · intro e ⟨f, d⟩
    rcases b e with h | ⟨A, mem, h, _⟩
    · exact h T (by simp) f
    · exact h (.inr fun path u at_ => ⟨T, (mem T).mpr ⟨by simp, f⟩, declares_iff.mpr (d path u at_)⟩)

theorem drops : Drops := by
  intro writesNumber table fuel T v wm p
  obtain ⟨a, b⟩ := readAsOneOf_spec (writesNumber := writesNumber) (drops := true) (fuel := fuel) (Ts := [T]) wm p
  constructor
  · intro w e
    obtain ⟨A, some, mem, good, _⟩ := a w e
    obtain ⟨T', m⟩ := List.exists_mem_of_ne_nil _ some
    cases List.mem_singleton.mp ((mem T').mp m).1
    have one (P : Ref → Prop) : (∃ T ∈ A, P T) ↔ P T := by
      constructor
      · rintro ⟨T', m', h⟩; cases List.mem_singleton.mp ((mem T').mp m').1; exact h
      · exact fun h => ⟨T, m, h⟩
    refine ⟨⟨good.fits T m, fun path u at_ => declares_iff.mp ((one _).mp (good.declared path u at_))⟩,
      good.less, fun path => ?_⟩
    rw [good.kept path, one, declares_iff]
  · intro e
    rcases b e with h | ⟨_, _, _, h⟩
    · exact h T (by simp)
    · cases h

theorem dropsNothingElse : DropsNothingElse := by
  intro writesNumber table fuel T v w wm p ⟨f, d⟩ e
  obtain ⟨A, _, mem, _, same⟩ := (readAsOneOf_spec (writesNumber := writesNumber) wm p).1 w e
  exact same (.inr fun path u at_ => ⟨T, (mem T).mpr ⟨by simp, f⟩, declares_iff.mpr (d path u at_)⟩)

theorem checksWhatFollows : ChecksWhatFollows := by
  intro writesNumber table fuel ns name v w wm p e
  unfold checkLater at e
  split at e
  · rename_i none
    cases e
    exact ⟨rfl, fun ⟨T, m⟩ => by rw [none] at m; cases m⟩
  · obtain ⟨A, some, mem, good, same⟩ := (readAsOneOf_spec (writesNumber := writesNumber) wm p).1 w e
    cases same (.inl rfl)
    obtain ⟨T, m⟩ := List.exists_mem_of_ne_nil _ some
    refine ⟨rfl, fun _ => ⟨⟨T, (mem T).mp m⟩, fun path u at_ => ?_⟩⟩
    obtain ⟨T, m, d⟩ := good.declared path u at_
    exact ⟨T, ((mem T).mp m).1, ((mem T).mp m).2, declares_iff.mp d⟩

/-! ## `findLiveTypes()` -/

theorem mem_under : (path, x) ∈ under s found ↔ ∃ rest, path = s :: rest ∧ (rest, x) ∈ found := by
  simp only [under, List.mem_map, Prod.exists, Prod.mk.injEq]
  constructor
  · rintro ⟨rest, y, z, m, rfl, rfl⟩; exact ⟨rest, rfl, m⟩
  · rintro ⟨rest, rfl, m⟩; exact ⟨rest, x.1, x.2, m, rfl, rfl⟩

theorem name_checksNothing (h : ChecksLater writesNumber table T v path u n) (e : T = .name s) : False := by
  induction h generalizing s with
  | here => cases e
  | inside _ t _ ih => subst e; cases t with | anything => exact ih rfl
  | member => cases e

theorem checksLater_place (h : ChecksLater writesNumber table (.place n) v path u m) :
    (∃ value later, table n = .live value later ∧ path = [] ∧ u = v ∧ m = n) ∨
    (∃ s rest w U, path = s :: rest ∧ Inside v s w ∧ InsideType writesNumber table (.place n) v s U ∧
      ChecksLater writesNumber table U w rest u m) ∨
    (∃ members T, table n = .union members ∧ T ∈ members ∧ Fits writesNumber table T v ∧
      ChecksLater writesNumber table T v path u m) := by
  cases h with
  | here e => exact .inl ⟨_, _, e, rfl, rfl, rfl⟩
  | inside i t h => exact .inr (.inl ⟨_, _, _, _, rfl, i, t, h⟩)
  | member e m f h => exact .inr (.inr ⟨_, _, e, m, f, h⟩)

theorem insideType_entry (t : InsideType writesNumber table (.place n) v s U) :
    (∃ a b, table n = .object a b) ∨ (∃ a b c, table n = .list a b c) ∨ (∃ a, table n = .map a) ∨
      ∃ a, table n = .set a := by
  cases t with
  | field e _ => exact .inl ⟨_, _, e⟩
  | item e => exact .inr (.inl ⟨_, _, _, e⟩)
  | entry e => exact .inr (.inr (.inl ⟨_, e⟩))
  | member e => exact .inr (.inr (.inr ⟨_, e⟩))

theorem live_inside {γ : Type} {g : γ → Option (List (List Step × Value × Nat))} {xs : List γ}
    (h : flatMapOf g xs = some found) (notLive : ∀ a b, table n ≠ .live a b) (notUnion : ∀ a, table n ≠ .union a)
    (right : γ → Step → Value → Prop)
    (reads : ∀ c s u, right c s u → Inside v s u → ∀ zs, g c = some zs → ∃ ys, zs = under s ys ∧ ∀ rest,
      (rest, x, k) ∈ ys ↔
        ∃ U, InsideType writesNumber table (.place n) v s U ∧ ChecksLater writesNumber table U u rest x k)
    (down : ∀ c ∈ xs, ∃ s u, right c s u ∧ Inside v s u) (up : ∀ s u, Inside v s u → ∃ c ∈ xs, right c s u) :
    (path, x, k) ∈ found ↔ ChecksLater writesNumber table (.place n) v path x k := by
  obtain ⟨mem, all⟩ := flatMapOf_some h
  rw [mem]
  constructor
  · rintro ⟨c, m, zs, e, mz⟩
    obtain ⟨s, u, r, i⟩ := down c m
    obtain ⟨ys, rfl, hy⟩ := reads c s u r i zs e
    obtain ⟨rest, rfl, my⟩ := mem_under.mp mz
    obtain ⟨U, t, h⟩ := (hy rest).mp my
    exact .inside i t h
  · intro h
    rcases checksLater_place h with ⟨_, _, e, _⟩ | ⟨s, rest, u, U, rfl, i, t, h⟩ | ⟨_, _, e, _⟩
    · exact absurd e (notLive _ _)
    · obtain ⟨c, m, r⟩ := up s u i
      obtain ⟨zs, e⟩ := all c m
      obtain ⟨ys, rfl, hy⟩ := reads c s u r i zs e
      exact ⟨c, m, _, e, mem_under.mpr ⟨rest, rfl, (hy rest).mpr ⟨U, t, h⟩⟩⟩
    · exact absurd e (notUnion _)

theorem findLiveTypes_some (wm : WellMade table) : ∀ fuel T v found, Proper v → Fits writesNumber table T v →
    findLiveTypes writesNumber table fuel T v = some found →
    ∀ path u n, (path, u, n) ∈ found ↔ ChecksLater writesNumber table T v path u n := by
  intro fuel
  induction fuel with
  | zero => intro T v found _ _ h; simp [findLiveTypes] at h
  | succ fuel ih =>
    intro T v found p f h path x k
    have nothing {n : Nat} (notLive : ∀ a b, table n ≠ .live a b) (notUnion : ∀ a, table n ≠ .union a)
        (none : ∀ s U, ¬ InsideType writesNumber table (.place n) v s U) (h : some [] = some found) :
        (path, x, k) ∈ found ↔ ChecksLater writesNumber table (.place n) v path x k := by
      cases h
      simp only [List.not_mem_nil, false_iff]
      intro h
      rcases checksLater_place h with ⟨_, _, e, _⟩ | ⟨_, _, _, _, _, _, t, _⟩ | ⟨_, _, e, _⟩
      · exact notLive _ _ e
      · exact none _ _ t
      · exact notUnion _ e
    cases id f with
    | scalar _ =>
      simp only [findLiveTypes, Option.some.injEq] at h; subst h
      simp only [List.not_mem_nil, false_iff]
      exact fun h => name_checksNothing h rfl
    | const e =>
      simp only [findLiveTypes, e] at h
      exact nothing (by simp [e]) (by simp [e]) (fun s U t => by have := insideType_entry t; simp_all) h
    | template e _ =>
      simp only [findLiveTypes, e] at h
      exact nothing (by simp [e]) (by simp [e]) (fun s U t => by have := insideType_entry t; simp_all) h
    | @object n types indexes fields e _ _ =>
      simp only [findLiveTypes, e] at h
      refine live_inside h (by simp [e]) (by simp [e]) (fun c s u => c = (match s with | .field k => k | _ => [], u) ∧
        ∃ k, s = .field k) ?_ ?_ ?_
      · rintro c s u ⟨rfl, k', rfl⟩ i zs hz
        simp only at hz
        split at hz
        · simp at hz
        · rename_i Us hUs
          simp only [Option.map_eq_some_iff] at hz
          obtain ⟨ys, hy, rfl⟩ := hz
          refine ⟨ys, rfl, fun rest => ?_⟩
          rw [(flatMapOf_some hy).1]
          constructor
          · rintro ⟨U, m, ws, e', mw⟩
            have t : InsideType writesNumber table (.place n) (.object fields) (.field k') U :=
              .field e ((getTypes_some wm hUs U).mp m)
            exact ⟨U, t, (ih U u ws (p.inside i) (insideType_fits f i t) e' _ _ _).mp mw⟩
          · rintro ⟨U, t, h⟩
            have m : U ∈ Us := (getTypes_some wm hUs U).mpr (by
              cases t with | field e' ft => rw [e] at e'; cases e'; exact ft)
            obtain ⟨ws, e'⟩ := (flatMapOf_some hy).2 U m
            exact ⟨U, m, ws, e', (ih U u ws (p.inside i) (insideType_fits f i t) e' _ _ _).mpr h⟩
      · rintro ⟨k', u⟩ m; exact ⟨.field k', u, ⟨rfl, k', rfl⟩, .field m⟩
      · intro s u i; cases i with | field m => exact ⟨_, m, rfl, _, rfl⟩
    | @list n first rest last items e _ =>
      simp only [findLiveTypes, e] at h
      refine live_inside h (by simp [e]) (by simp [e]) (fun c s u => c.1 = u ∧ s = .item c.2) ?_ ?_ ?_
      · rintro ⟨_, j⟩ s u ⟨rfl, rfl⟩ i zs hz
        simp only [Option.map_eq_some_iff] at hz
        obtain ⟨ys, hy, rfl⟩ := hz
        refine ⟨ys, rfl, fun rest => ?_⟩
        rw [ih _ _ ys (p.inside i) (insideType_fits f i (.item e)) hy]
        exact ⟨fun h => ⟨_, .item e, h⟩, fun ⟨U, t, h⟩ => by cases t with | item e' => rw [e] at e'; cases e'; exact h⟩
      · rintro ⟨u, j⟩ m; exact ⟨.item j, u, ⟨rfl, rfl⟩, .item (List.mem_zipIdx_iff_getElem?.mp m)⟩
      · intro s u i; cases i with | item m => exact ⟨(u, _), List.mem_zipIdx_iff_getElem?.mpr m, rfl, rfl⟩
    | @map n item entries e _ =>
      simp only [findLiveTypes, e] at h
      refine live_inside h (by simp [e]) (by simp [e]) (fun c s u => .list [c.1.1, c.1.2] = u ∧ s = .item c.2) ?_ ?_ ?_
      · rintro ⟨⟨_, _⟩, j⟩ s u ⟨rfl, rfl⟩ i zs hz
        simp only [Option.map_eq_some_iff] at hz
        obtain ⟨ys, hy, rfl⟩ := hz
        refine ⟨ys, rfl, fun rest => ?_⟩
        rw [ih _ _ ys (p.inside i) (insideType_fits f i (.entry e)) hy]
        exact ⟨fun h => ⟨_, .entry e, h⟩,
          fun ⟨U, t, h⟩ => by cases t with | entry e' => rw [e] at e'; cases e'; exact h⟩
      · rintro ⟨⟨k', u⟩, j⟩ m; exact ⟨.item j, _, ⟨rfl, rfl⟩, .entry (List.mem_zipIdx_iff_getElem?.mp m)⟩
      · intro s u i; cases i with | entry m => exact ⟨(_, _), List.mem_zipIdx_iff_getElem?.mpr m, rfl, rfl⟩
    | @set n item items e _ =>
      simp only [findLiveTypes, e] at h
      refine live_inside h (by simp [e]) (by simp [e]) (fun c s u => c.1 = u ∧ s = .item c.2) ?_ ?_ ?_
      · rintro ⟨_, j⟩ s u ⟨rfl, rfl⟩ i zs hz
        simp only [Option.map_eq_some_iff] at hz
        obtain ⟨ys, hy, rfl⟩ := hz
        refine ⟨ys, rfl, fun rest => ?_⟩
        rw [ih _ _ ys (p.inside i) (insideType_fits f i (.member e)) hy]
        exact ⟨fun h => ⟨_, .member e, h⟩,
          fun ⟨U, t, h⟩ => by cases t with | member e' => rw [e] at e'; cases e'; exact h⟩
      · rintro ⟨u, j⟩ m; exact ⟨.item j, u, ⟨rfl, rfl⟩, .member (List.mem_zipIdx_iff_getElem?.mp m)⟩
      · intro s u i; cases i with | member m => exact ⟨(u, _), List.mem_zipIdx_iff_getElem?.mpr m, rfl, rfl⟩
    | union e _ _ =>
      simp only [findLiveTypes, e] at h
      split at h
      · simp at h
      · rename_i accepting ha
        have mem := mem_accepting wm p ha
        rw [(flatMapOf_some h).1]
        constructor
        · rintro ⟨T, m, zs, e', mz⟩
          exact .member e ((mem T).mp m).1 ((mem T).mp m).2 ((ih T v zs p ((mem T).mp m).2 e' _ _ _).mp mz)
        · intro h'
          rcases checksLater_place h' with ⟨_, _, e', _⟩ | ⟨_, _, _, _, _, _, t, _⟩ | ⟨_, T, e', m, f, h'⟩
          · rw [e] at e'; cases e'
          · have := insideType_entry t; simp_all
          · rw [e] at e'; cases e'
            obtain ⟨zs, e'⟩ := (flatMapOf_some h).2 T ((mem T).mpr ⟨m, f⟩)
            exact ⟨T, (mem T).mpr ⟨m, f⟩, zs, e', (ih T v zs p f e' _ _ _).mpr h'⟩
    | live e _ =>
      simp only [findLiveTypes, e, Option.some.injEq] at h; subst h
      simp only [List.mem_singleton, Prod.mk.injEq]
      constructor
      · rintro ⟨rfl, rfl, rfl⟩; exact .here e
      · intro h
        rcases checksLater_place h with ⟨_, _, _, a, b, c⟩ | ⟨_, _, _, _, _, _, t, _⟩ | ⟨_, _, e', _⟩
        · exact ⟨a, b, c⟩
        · have := insideType_entry t; simp_all
        · rw [e] at e'; cases e'

theorem findsLive : FindsLive := by
  intro writesNumber table fuel T v found wm p f h path u n
  rw [findLiveTypes_some wm fuel T v found p f h, checksLater_iff p]

theorem typeAt_fits (h : TypeAt writesNumber table T v path U) (p : Proper v) (f : Fits writesNumber table T v)
    (a : At v path u) : Fits writesNumber table U u := by
  induction h with
  | here => cases a; exact f
  | inside i t _ ih =>
    cases a with | inside j a => cases inside_unique p i j; exact ih (p.inside i) (insideType_fits f i t) a
  | member _ _ g _ ih => exact ih p g a

theorem typeAt_trans (h : TypeAt writesNumber table T v path U) (p : Proper v) (a : At v path u)
    (g : TypeAt writesNumber table U u [] W) : TypeAt writesNumber table T v path W := by
  induction h with
  | here => cases a; exact g
  | inside i t _ ih =>
    cases a with | inside j a => cases inside_unique p i j; exact .inside i t (ih (p.inside i) a g)
  | member e m f _ ih => exact .member e m f (ih p a g)

theorem opaque_type {kind : Kind} {id : Nat} (f : Fits writesNumber table U (.opaque kind id)) :
    (∃ n, TypeAt writesNumber table U (.opaque kind id) [] (.place n) ∧ IsLive table n) ∨
      ∃ s, TypeAt writesNumber table U (.opaque kind id) [] (.name s) := by
  generalize h : Value.opaque kind id = v at f ⊢
  induction f with
  | scalar _ => exact .inr ⟨_, .here⟩
  | const _ => rename_i c _; cases c <;> cases h
  | live e _ => exact .inl ⟨_, .here, _, _, e⟩
  | union e m f ih =>
    rcases ih h with ⟨n, t, l⟩ | ⟨s, t⟩
    · exact .inl ⟨n, .member e m f t, l⟩
    · exact .inr ⟨s, .member e m f t⟩
  | _ => cases h

theorem forgetsNone : ForgetsNone := by
  intro writesNumber table fuel T v found wm p ⟨f, d⟩ h path kind id a
  obtain ⟨U, t⟩ := d path _ a
  rcases opaque_type (typeAt_fits t p f a) with ⟨n, g, l⟩ | ⟨s, g⟩
  · exact .inl ⟨n, (findsLive _ _ _ _ _ _ wm p f h _ _ _).mpr ⟨a, typeAt_trans t p a g, l⟩⟩
  · exact .inr ⟨s, typeAt_trans t p a g⟩

mutual
/-- How many levels a value has. An entry of a `Map` counts as one, as it's read as a list. -/
def height : Value → Nat
  | .list items => heightOfItems items + 1
  | .object fields => heightOfFields fields + 1
  | .map entries => heightOfEntries entries + 2
  | .set items => heightOfItems items + 1
  | _ => 0
def heightOfItems : List Value → Nat
  | [] => 0
  | v :: items => max (height v) (heightOfItems items)
def heightOfFields : List (Text × Value) → Nat
  | [] => 0
  | (_, v) :: fields => max (height v) (heightOfFields fields)
def heightOfEntries : List (Value × Value) → Nat
  | [] => 0
  | (k, v) :: entries => max (max (height k) (height v)) (heightOfEntries entries)
end

/-- How many unions are inside each other, from `T` on -/
def unions (rank : Nat → Nat) : Ref → Nat
  | .name _ => 0
  | .place n => rank n + 1

/-! ## It ends -/

theorem height_item : ∀ {items : List Value}, v ∈ items → height v ≤ heightOfItems items
  | [], h => by simp at h
  | w :: items, h => by
    rw [heightOfItems]
    rcases List.mem_cons.mp h with rfl | h
    · omega
    · have := height_item h; omega

theorem height_field : ∀ {fields : List (Text × Value)}, (k, v) ∈ fields → height v ≤ heightOfFields fields
  | [], h => by simp at h
  | (_, w) :: fields, h => by
    rw [heightOfFields]
    rcases List.mem_cons.mp h with h | h
    · cases h; omega
    · have := height_field h; omega

theorem height_entry : ∀ {entries : List (Value × Value)}, (k, v) ∈ entries →
    height (.list [k, v]) ≤ heightOfEntries entries + 1
  | [], h => by simp at h
  | (_, _) :: entries, h => by
    rw [heightOfEntries]
    rcases List.mem_cons.mp h with h | h
    · cases h; simp only [height, heightOfItems]; omega
    · have := height_entry h; omega

theorem height_getField (fields : List (Text × Value)) (k : Text) :
    height (getField fields k) ≤ heightOfFields fields := by
  rcases getField_or fields k with h | ⟨_, h⟩
  · exact height_field h
  · rw [h]; simp [height]

theorem height_getItem (items : List Value) (i : Nat) : height (getItem items i) ≤ heightOfItems items := by
  unfold getItem
  cases h : items[i]? with
  | none => simp [height]
  | some v => exact height_item (List.mem_iff_getElem?.mpr ⟨i, h⟩)

theorem unions_le (nl : NoLoops table rank most) (T : Ref) : unions rank T ≤ most + 1 := by
  cases T with
  | name => simp [unions]
  | place n => have := nl.most (n := n); simp [unions]; exact this

theorem unions_member (nl : NoLoops table rank most) (e : table n = .union members) (m : T ∈ members) :
    unions rank T < unions rank (.place n) := by
  cases T with
  | name => simp [unions]
  | place k => have := nl.union e m; simp [unions]; exact this

theorem unions_live (wm : WellMade table) (e : table n = .live value later) : unions rank value = 0 := by
  rcases wm.live e with rfl | rfl | ⟨_, rfl⟩ <;> rfl

/-- One level less leaves enough for the unions of the next type. -/
theorem lower (most : Nat) (b : Nat) (h : a < b) : a * (most + 1) + (most + 1) ≤ b * (most + 1) := by
  have := Nat.mul_le_mul_right (most + 1) (Nat.succ_le_of_lt h)
  rwa [Nat.succ_mul] at this

theorem isTag_ends (nl : NoLoops table rank most) : ∀ fuel T, unions rank T < fuel → isTag table fuel T ≠ none := by
  intro fuel
  induction fuel with
  | zero => intro T h; omega
  | succ fuel ih =>
    intro T h
    cases T with
    | name => simp [isTag]
    | place n =>
      cases e : table n with
      | union members =>
        simp only [isTag, e]
        intro stuck
        obtain ⟨T, m, stuck⟩ := allOf_none stuck
        try dsimp only at stuck
        have := unions_member nl e m
        exact ih T (by omega) stuck
      | _ => simp [isTag, e]

theorem looksLike_ends (wm : WellMade table) (nl : NoLoops table rank most) : ∀ fuel T v,
    height v * (most + 1) + unions rank T < fuel → looksLike writesNumber table fuel T v ≠ none := by
  intro fuel
  induction fuel with
  | zero => intro T v h; omega
  | succ fuel ih =>
    intro T v h stuck
    cases T with
    | name => simp [looksLike] at stuck
    | place n =>
      simp only [looksLike] at stuck
      split at stuck
      · simp at stuck
      · simp at stuck
      · rename_i types _ fields e
        have low (u : Value) (l : height u ≤ heightOfFields fields) :=
          lower most (heightOfFields fields + 1) (Nat.lt_succ_of_le l)
        simp only [height, unions] at h
        split at stuck
        · rename_i why
          obtain ⟨⟨k, T⟩, _, stuck⟩ := filterOf_none why
          try dsimp only at stuck
          have := unions_le nl T
          have := low .undefined (by simp [height])
          exact isTag_ends nl fuel T (by omega) stuck
        · obtain ⟨⟨k, T⟩, _, stuck⟩ := allOf_none stuck
          try dsimp only at stuck
          have := unions_le nl T
          have := low _ (height_getField fields k)
          exact ih _ _ (by omega) stuck
      · simp at stuck
      · simp at stuck
      · simp at stuck
      · rename_i e
        obtain ⟨T, m, stuck⟩ := anyOf_none stuck
        try dsimp only at stuck
        have := unions_member nl e m
        exact ih _ _ (by omega) stuck
      · rename_i e
        have := unions_live (rank := rank) wm e
        simp only [unions] at h
        exact ih _ _ (by omega) stuck
      · simp at stuck

theorem getTypes_ends (wm : WellMade table) (nl : NoLoops table rank most) (h : most + 1 < fuel) :
    getTypes writesNumber table fuel types indexes k ≠ none := by
  intro stuck
  obtain ⟨key, _, _, stuck⟩ := getTypes_none stuck
  have := unions_le nl key
  exact looksLike_ends wm nl fuel key _ (by simp [height]; omega) stuck

theorem accepts_ends (wm : WellMade table) (nl : NoLoops table rank most) : ∀ fuel T v,
    height v * (most + 1) + unions rank T < fuel → accepts writesNumber table fuel T v ≠ none := by
  intro fuel
  induction fuel with
  | zero => intro T v h; omega
  | succ fuel ih =>
    intro T v h stuck
    cases T with
    | name => simp [accepts] at stuck
    | place n =>
      simp only [accepts] at stuck
      split at stuck
      · simp at stuck
      · simp at stuck
      · rename_i types indexes fields e
        have low (u : Value) (l : height u ≤ heightOfFields fields) :=
          lower most (heightOfFields fields + 1) (Nat.lt_succ_of_le l)
        simp only [height, unions] at h
        split at stuck
        · obtain ⟨⟨k, u⟩, m, stuck⟩ := allOf_none stuck
          try dsimp only at stuck
          have := low _ (height_field m)
          split at stuck
          · simp at stuck
          · try simp only at stuck
            split at stuck
            · rename_i why; exact getTypes_ends wm nl (by omega) why
            · obtain ⟨T, _, stuck⟩ := allOf_none stuck
              try dsimp only at stuck
              have := unions_le nl T
              exact ih _ _ (by omega) stuck
        · obtain ⟨⟨k, T⟩, _, stuck⟩ := allOf_none stuck
          try dsimp only at stuck
          have := unions_le nl T
          have := low _ (height_getField fields k)
          exact ih _ _ (by omega) stuck
      · rename_i first rest last items e
        obtain ⟨i, _, stuck⟩ := allOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        have := lower most (heightOfItems items + 1) (Nat.lt_succ_of_le (height_getItem items i))
        have := unions_le nl (itemType first rest last (countItems items.length first last) i)
        exact ih _ _ (by omega) stuck
      · rename_i item entries e
        obtain ⟨⟨k, u⟩, m, stuck⟩ := allOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        have := lower most (heightOfEntries entries + 2) (Nat.lt_succ_of_le (height_entry m))
        have := unions_le nl item
        exact ih _ _ (by omega) stuck
      · rename_i item items e
        obtain ⟨u, m, stuck⟩ := allOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        have := lower most (heightOfItems items + 1) (Nat.lt_succ_of_le (height_item m))
        have := unions_le nl item
        exact ih _ _ (by omega) stuck
      · rename_i members e
        split at stuck
        · rename_i why
          obtain ⟨T, m, stuck⟩ := filterOf_none why
          try dsimp only at stuck
          have := unions_member nl e m
          exact looksLike_ends wm nl fuel _ _ (by omega) stuck
        · rename_i fitting hf
          obtain ⟨T, m, stuck⟩ := anyOf_none stuck
          try dsimp only at stuck
          have := unions_member nl e (((filterOf_some hf).1 T).mp m).1
          exact ih _ _ (by omega) stuck
      · rename_i e
        have := unions_live (rank := rank) wm e
        simp only [unions] at h
        exact ih _ _ (by omega) stuck
      · simp at stuck

theorem getAccepting_ends (wm : WellMade table) (nl : NoLoops table rank most) : ∀ fuel T v,
    height v * (most + 1) + unions rank T < fuel → getAccepting writesNumber table fuel T v ≠ none := by
  intro fuel
  induction fuel with
  | zero => intro T v h; omega
  | succ fuel ih =>
    intro T v h stuck
    cases T with
    | name => simp [getAccepting] at stuck
    | place n =>
      simp only [getAccepting] at stuck
      split at stuck
      · rename_i members e
        split at stuck
        · rename_i why
          obtain ⟨T, m, stuck⟩ := filterOf_none why
          try dsimp only at stuck
          have := unions_member nl e m
          exact accepts_ends wm nl fuel _ _ (by omega) stuck
        · rename_i accepting ha
          obtain ⟨T, m, stuck⟩ := flatMapOf_none stuck
          try dsimp only at stuck
          have := unions_member nl e (((filterOf_some ha).1 T).mp m).1
          exact ih _ _ (by omega) stuck
      · simp at stuck

theorem findsUndeclared_ends (wm : WellMade table) (nl : NoLoops table rank most) : ∀ fuel T v,
    height v * (most + 1) + unions rank T < fuel → findsUndeclared writesNumber table fuel T v ≠ none := by
  intro fuel
  induction fuel with
  | zero => intro T v h; omega
  | succ fuel ih =>
    intro T v h stuck
    cases T with
    | name => simp [findsUndeclared] at stuck
    | place n =>
      simp only [findsUndeclared] at stuck
      split at stuck
      · rename_i types indexes fields e
        simp only [height, unions] at h
        split at stuck
        · obtain ⟨⟨k, u⟩, m, stuck⟩ := anyOf_none stuck
          try dsimp only at stuck
          have := lower most (heightOfFields fields + 1) (Nat.lt_succ_of_le (height_field m))
          split at stuck
          · simp at stuck
          · try simp only at stuck
            split at stuck
            · rename_i why; exact getTypes_ends wm nl (by omega) why
            · simp at stuck
            · obtain ⟨T, _, stuck⟩ := anyOf_none stuck
              have := unions_le nl T
              exact ih _ _ (by omega) stuck
        · obtain ⟨⟨k, T⟩, _, stuck⟩ := anyOf_none stuck
          try dsimp only at stuck
          have := unions_le nl T
          have := lower most (heightOfFields fields + 1) (Nat.lt_succ_of_le (height_getField fields k))
          exact ih _ _ (by omega) stuck
      · rename_i first rest last items e
        obtain ⟨i, _, stuck⟩ := anyOf_none stuck
        simp only [height, unions] at h
        have := lower most (heightOfItems items + 1) (Nat.lt_succ_of_le (height_getItem items i))
        have := unions_le nl (itemType first rest last (countItems items.length first last) i)
        exact ih _ _ (by omega) stuck
      · rename_i item entries e
        obtain ⟨⟨k, u⟩, m, stuck⟩ := anyOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        have := lower most (heightOfEntries entries + 2) (Nat.lt_succ_of_le (height_entry m))
        have := unions_le nl item
        exact ih _ _ (by omega) stuck
      · rename_i item items e
        obtain ⟨u, m, stuck⟩ := anyOf_none stuck
        simp only [height, unions] at h
        have := lower most (heightOfItems items + 1) (Nat.lt_succ_of_le (height_item m))
        have := unions_le nl item
        exact ih _ _ (by omega) stuck
      · rename_i members e
        split at stuck
        · rename_i why
          obtain ⟨T, m, why⟩ := filterOf_none why
          have := unions_member nl e m
          exact looksLike_ends wm nl fuel _ _ (by omega) why
        · rename_i fitting hf
          split at stuck
          · rename_i why
            obtain ⟨T, m, why⟩ := findOf_none why
            have := unions_member nl e (((filterOf_some hf).1 T).mp m).1
            exact accepts_ends wm nl fuel _ _ (by omega) why
          · simp at stuck
          · rename_i m hm
            have := unions_member nl e (((filterOf_some hf).1 m).mp ((findOf_some hm).1 _ rfl).1).1
            exact ih _ _ (by omega) stuck
      · simp at stuck

theorem readAsAllOf_ends {drops : Bool} (wm : WellMade table) (nl : NoLoops table rank most) : ∀ fuel Ts v,
    height v * (most + 1) + most + 2 < fuel → readAsAllOf writesNumber table drops fuel Ts v ≠ .running := by
  intro fuel
  induction fuel with
  | zero => intro Ts v h; omega
  | succ fuel ih =>
    intro Ts v h
    unfold readAsAllOf
    split
    · rename_i why
      obtain ⟨T, _, stuck⟩ := flatMapOf_none why
      try dsimp only at stuck
      have := unions_le nl T
      exact absurd stuck (getAccepting_ends wm nl fuel T v (by omega))
    · rename_i ls _
      split
      · simp
      · split
        · rename_i fields _
          simp only [height] at h
          split
          · rename_i e
            obtain ⟨k, u, m, e⟩ := readFields_stops.2 e
            have := lower most (heightOfFields fields + 1) (Nat.lt_succ_of_le (height_field m))
            unfold readField at e
            split at e
            · rename_i why
              obtain ⟨T, _, stuck⟩ := flatMapOf_none why
              try dsimp only at stuck
              unfold getFieldTypes at stuck
              split at stuck
              · simp at stuck
              · split at stuck
                · exact absurd stuck (getTypes_ends wm nl (by omega))
                · simp at stuck
            · split at e <;> cases e
            · split at e
              · rename_i why; exact absurd why (ih _ _ (by omega))
              · cases e
              · cases e
          · simp
          · simp
        · rename_i items _
          simp only [height] at h
          split
          · rename_i e
            obtain ⟨⟨u, i⟩, m, e⟩ := readEach_running e
            try dsimp only at e
            have := lower most (heightOfItems items + 1)
              (Nat.lt_succ_of_le (height_item (v := u)
                (List.mem_iff_getElem?.mpr ⟨i, List.mem_zipIdx_iff_getElem?.mp m⟩)))
            exact absurd e (ih _ _ (by omega))
          · simp
          · simp
        · rename_i entries _
          simp only [height] at h
          split
          · rename_i e
            obtain ⟨⟨k, u⟩, m, e⟩ := readEach_running e
            try dsimp only at e
            have := lower most (heightOfEntries entries + 2) (Nat.lt_succ_of_le (height_entry m))
            exact absurd e (ih _ _ (by omega))
          · simp
          · simp
        · rename_i items _
          simp only [height] at h
          split
          · rename_i e
            obtain ⟨u, m, e⟩ := readEach_running e
            try dsimp only at e
            have := lower most (heightOfItems items + 1) (Nat.lt_succ_of_le (height_item m))
            exact absurd e (ih _ _ (by omega))
          · simp
          · simp
        · simp

theorem findLiveTypes_ends (wm : WellMade table) (nl : NoLoops table rank most) : ∀ fuel T v,
    height v * (most + 1) + unions rank T < fuel → findLiveTypes writesNumber table fuel T v ≠ none := by
  intro fuel
  induction fuel with
  | zero => intro T v h; omega
  | succ fuel ih =>
    intro T v h stuck
    cases T with
    | name => simp [findLiveTypes] at stuck
    | place n =>
      simp only [findLiveTypes] at stuck
      split at stuck
      · simp at stuck
      · rename_i members e
        split at stuck
        · rename_i why
          obtain ⟨T, m, stuck⟩ := filterOf_none why
          try dsimp only at stuck
          have := unions_member nl e m
          exact accepts_ends wm nl fuel _ _ (by omega) stuck
        · rename_i accepting ha
          obtain ⟨T, m, stuck⟩ := flatMapOf_none stuck
          try dsimp only at stuck
          have := unions_member nl e (((filterOf_some ha).1 T).mp m).1
          exact ih _ _ (by omega) stuck
      · rename_i types indexes fields e
        obtain ⟨⟨k, u⟩, m, stuck⟩ := flatMapOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        have := lower most (heightOfFields fields + 1) (Nat.lt_succ_of_le (height_field m))
        try simp only at stuck
        split at stuck
        · rename_i why; exact getTypes_ends wm nl (by omega) why
        · simp only [Option.map_eq_none_iff] at stuck
          obtain ⟨T, _, stuck⟩ := flatMapOf_none stuck
          try dsimp only at stuck
          have := unions_le nl T
          exact ih _ _ (by omega) stuck
      · rename_i first rest last items e
        obtain ⟨⟨u, i⟩, m, stuck⟩ := flatMapOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        simp only [Option.map_eq_none_iff] at stuck
        have := lower most (heightOfItems items + 1)
          (Nat.lt_succ_of_le (height_item (v := u)
            (List.mem_iff_getElem?.mpr ⟨i, List.mem_zipIdx_iff_getElem?.mp m⟩)))
        have := unions_le nl (itemType first rest last (countItems items.length first last) i)
        exact ih _ _ (by omega) stuck
      · rename_i item entries e
        obtain ⟨⟨⟨k, u⟩, i⟩, m, stuck⟩ := flatMapOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        simp only [Option.map_eq_none_iff] at stuck
        have := lower most (heightOfEntries entries + 2)
          (Nat.lt_succ_of_le (height_entry (k := k) (v := u)
            (List.mem_iff_getElem?.mpr ⟨i, List.mem_zipIdx_iff_getElem?.mp m⟩)))
        have := unions_le nl item
        exact ih _ _ (by omega) stuck
      · rename_i item items e
        obtain ⟨⟨u, i⟩, m, stuck⟩ := flatMapOf_none stuck
        try dsimp only at stuck
        simp only [height, unions] at h
        simp only [Option.map_eq_none_iff] at stuck
        have := lower most (heightOfItems items + 1)
          (Nat.lt_succ_of_le (height_item (v := u)
            (List.mem_iff_getElem?.mpr ⟨i, List.mem_zipIdx_iff_getElem?.mp m⟩)))
        have := unions_le nl item
        exact ih _ _ (by omega) stuck
      · simp at stuck

theorem ends : Ends := by
  intro writesNumber table rank most wm nl T v
  refine ⟨height v * (most + 1) + most + 3, fun fuel h drops => ?_⟩
  have := unions_le nl T
  refine ⟨?_, findLiveTypes_ends wm nl fuel T v (by omega)⟩
  unfold read readAsOneOf
  split
  · rename_i why
    obtain ⟨T', m, why⟩ := filterOf_none why
    cases List.mem_singleton.mp m
    exact absurd why (accepts_ends wm nl fuel T v (by omega))
  · simp
  · rename_i T' others hA
    cases List.mem_singleton.mp (((filterOf_some hA).1 T').mp (by simp)).1
    split
    · rename_i why; exact absurd why (findsUndeclared_ends wm nl fuel T v (by omega))
    · simp
    · exact readAsAllOf_ends wm nl fuel _ v (by omega)

end

end Shield
