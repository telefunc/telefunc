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

/-- The type of the item `i` in a list of `count` items. Without a `rest`, only `undefined` may follow: an argument that a
page leaves out, `f('a', undefined)`. -/
def itemType (first : List Ref) (rest : Option Ref) (last : List Ref) (count i : Nat) : Ref :=
  if i < first.length then first.getD i (.name .never)
  else if i < count - last.length then rest.getD (.name .undefined)
  else last.getD (i - (count - last.length)) (.name .never)

/-- `v` has everything that a type asks for. It may have fields that the type doesn't declare: `Declares` is about them. -/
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

/-- `T` declares the place `path` of `v`. In a union, a member that `v` fits has to. So a value of `{ a: 1 } | { b: 2 }`
can have both fields, as for TypeScript. -/
inductive Declares : Ref → Value → List Step → Prop where
  | here : Declares T v []
  | inside : Inside v step u → InsideType writesNumber table T v step U → Declares U u path → Declares T v (step :: path)
  | member : table n = .union members → m ∈ members → Fits writesNumber table m v → Declares m v path →
      Declares (.place n) v path

/-- **`v` is of the type `T`:** it has everything that `T` asks for, and `T` declares every place in it. -/
def Of (T : Ref) (v : Value) : Prop :=
  Fits writesNumber table T v ∧ ∀ path u, At v path u → Declares writesNumber table T v path

/-- The same for a value that is of one of several types, as for a union of them -/
def OfOneOf (Ts : List Ref) (v : Value) : Prop :=
  (∃ T ∈ Ts, Fits writesNumber table T v) ∧
    ∀ path u, At v path u → ∃ T ∈ Ts, Fits writesNumber table T v ∧ Declares writesNumber table T v path

/-- `T` says that `u`, at `path` of `v`, is a function or an object of a package, whose place in the table is `n`: what a
page sends for it later on has the types that `n` gives. A member of a union that `v` doesn't fit says nothing. -/
inductive ChecksLater : Ref → Value → List Step → Value → Nat → Prop where
  | here : table n = .live value later → ChecksLater (.place n) v [] v n
  | inside : Inside v step w → InsideType writesNumber table T v step U → ChecksLater U w path u n →
      ChecksLater T v (step :: path) u n
  | member : table place = .union members → m ∈ members → Fits writesNumber table m v →
      ChecksLater m v path u n → ChecksLater (.place place) v path u n

/-- **What `shield.type` returns for `v`:** the places that `T` declares, and no others. -/
def Kept (T : Ref) (v w : Value) : Prop :=
  ∀ path, (∃ u, At w path u) ↔ (∃ u, At v path u) ∧ Declares writesNumber table T v path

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
  /-- `FunctionReader.ts` and `TypeReader.ts` write a name there: `function`, `instance`, or that of a package's type. -/
  live : table n = .live value later →
    value = .name .function ∨ value = .name .instance ∨ ∃ name, value = .name (.package name)

/-- Each cycle of the table passes a field or an item: a union doesn't contain itself directly. TypeScript guarantees it,
with the error "Type alias circularly references itself". `rank` is how many unions are inside each other. -/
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

/-! ## `read()`

It asks two questions, `accepts()` and `readAsOneOf()`. -/

/-- Whether `v` is of the type, whatever other fields it has -/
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

/-- The types that a value of the type is of, a union replaced by those of its members that accept the value -/
def getAccepting : Nat → Ref → Value → Option (List Ref)
  | 0, _, _ => none
  | fuel + 1, T, v => match T with
    | .name _ => some [T]
    | .place n => match table n with
      | .union members => match filterOf (accepts writesNumber table fuel · v) members with
        | none => none
        | some accepting => flatMapOf (getAccepting fuel · v) accepting
      | _ => some [T]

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

/-- `any`, `{}` and `object` -/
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

/-- Reads the field `k`, `Ts` being the types of its object: as all types that they give to it. `read` is
`readAsAllOf()`. -/
def readField (drops : Bool) (read : List Ref → Value → Read Value) (fuel : Nat) (Ts : List Ref) (k : Text) (u : Value) :
    Read (Option Value) :=
  match flatMapOf (getFieldTypes writesNumber table fuel k) Ts with
  | none => .running
  | some [] => if drops then .gets none else .refused
  | some Us => match read Us u with
    | .running => .running
    | .refused => .refused
    | .gets w => .gets (some w)

/-- Reads a value that all `Ts` accept. A field that none of them declares is left out if `drops` (`shield.type`), else the
value is refused (the automatic checks). -/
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

/-- Reads a value as one of `Ts` -/
def readAsOneOf (drops : Bool) (fuel : Nat) (Ts : List Ref) (v : Value) : Read Value :=
  match filterOf (accepts writesNumber table fuel · v) Ts with
  | none => .running
  | some [] => .refused
  | some accepting => readAsAllOf writesNumber table drops fuel accepting v

/-- `check.read(type, value)` -/
def read (drops : Bool) (fuel : Nat) (T : Ref) (v : Value) : Read Value :=
  readAsOneOf writesNumber table drops fuel [T] v

/-! ## `findLiveTypes.ts` and `LaterCheck.ts` -/

def under (step : Step) (found : List (List Step × Value × Nat)) : List (List Step × Value × Nat) :=
  found.map fun (path, live) => (step :: path, live)

/-- The functions and the objects of packages in `v`: where each is, and the place of its type in the table. `walk()` has
a list of what's left and remembers what it has seen, which changes the order only. -/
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

/-- **The automatic checks accept a value exactly when it's of the type,** and the telefunction gets the value itself. -/
def Exact : Prop := ∀ writesNumber table fuel T v, WellMade table → Proper v →
  (∀ w, read writesNumber table false fuel T v = .gets w → w = v ∧ Of writesNumber table T v) ∧
  (read writesNumber table false fuel T v = .refused → ¬ Of writesNumber table T v)

/-- **What `shield.type` returns** is of the type. It's `v` without the fields that the type doesn't declare, and with all
others. It refuses only a value that lacks something. -/
def Drops : Prop := ∀ writesNumber table fuel T v, WellMade table → Proper v →
  (∀ w, read writesNumber table true fuel T v = .gets w →
    Of writesNumber table T w ∧ Less w v ∧ Kept writesNumber table T v w) ∧
  (read writesNumber table true fuel T v = .refused → ¬ Fits writesNumber table T v)

/-- A value of the type is returned as it is: also what `shield.type` returned, read again. -/
def DropsNothingElse : Prop := ∀ writesNumber table fuel T v w, WellMade table → Proper v → Of writesNumber table T v →
  read writesNumber table true fuel T v = .gets w → w = v

/-- **Each function, channel or object of a package in an accepted value is found, with each type that its place has.** No
other is: not that of a union member which refuses the value. -/
def FindsLive : Prop := ∀ writesNumber table fuel T v found, WellMade table → Proper v → Fits writesNumber table T v →
  findLiveTypes writesNumber table fuel T v = some found →
  ∀ path u n, (path, u, n) ∈ found ↔ ChecksLater writesNumber table T v path u n

/-- **What a page sends for it later on is of the type that one of its places gives it.** Nothing is checked only if no
place gives it a type. -/
def ChecksWhatFollows : Prop := ∀ writesNumber table fuel ns name v w, WellMade table → Proper v →
  checkLater writesNumber table fuel ns name v = .gets w → w = v ∧
    ((∃ T, T ∈ getLaterTypes table ns name) → OfOneOf writesNumber table (getLaterTypes table ns name) v)

/-- **It ends:** there is an amount of fuel that is enough for a value, and so is any larger one. -/
def Ends : Prop := ∀ writesNumber table rank most, WellMade table → NoLoops table rank most → ∀ T v, ∃ enough,
  ∀ fuel, enough ≤ fuel → ∀ drops, read writesNumber table drops fuel T v ≠ .running ∧
    findLiveTypes writesNumber table fuel T v ≠ none

end Shield
