// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::marker::PhantomData;

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, Visitor},
};

use super::{Quantifier, bool_null::key_is_present, key::Key, key_name::KeyName};

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct InnerFunc<T>(pub(crate) Vec<FuncKeyValue<T>>);

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct FuncKeyValue<T> {
    pub key: Key,
    pub values: T,
}

impl<T> InnerFunc<T> {
    pub(super) fn keys(&self) -> impl Iterator<Item = &Key> {
        self.0.iter().map(|entry| &entry.key)
    }

    pub fn key_names(&self) -> impl Iterator<Item = String> + '_ {
        self.keys().map(Key::name)
    }

    pub fn contains_key_name(&self, key_name: &KeyName) -> bool {
        self.keys().any(|key| key.is(key_name))
    }

    // Negated comparisons without an explicit qualifier require every value to match.
    // An absent or empty set has the same result as all/any on an empty iterator.
    pub(super) fn evaluate_scalar<'a, P: Fn(&str) -> bool>(
        &'a self,
        quantifier: Quantifier,
        if_exists: bool,
        negated: bool,
        values: &HashMap<String, Vec<String>>,
        predicate_for: impl Fn(&'a FuncKeyValue<T>) -> P,
    ) -> bool {
        let require_all = match quantifier {
            Quantifier::ForAllValues => true,
            Quantifier::ForAnyValue => false,
            Quantifier::None => negated,
        };
        self.0.iter().all(|inner| {
            if if_exists && !key_is_present(&inner.key, values) {
                return true;
            }
            let Some(actual) = values.get(inner.key.name().as_str()).filter(|v| !v.is_empty()) else {
                return require_all;
            };
            let predicate = predicate_for(inner);
            let mut actual = actual.iter().map(String::as_str);
            if require_all {
                actual.all(predicate)
            } else {
                actual.any(predicate)
            }
        })
    }
}

impl<T: Serialize> Serialize for InnerFunc<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(Some(self.0.len()))?;

        for kv in self.0.iter() {
            map.serialize_key(&kv.key)?;
            map.serialize_value(&kv.values)?;
        }

        map.end()
    }
}

impl<'de, T> Deserialize<'de> for InnerFunc<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct FuncVisitor<T>(PhantomData<T>);
        impl<'v, T> Visitor<'v> for FuncVisitor<T>
        where
            T: Deserialize<'v>,
        {
            type Value = InnerFunc<T>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("struct StringFunc")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: de::MapAccess<'v>,
            {
                use serde::de::Error;

                let mut inner = Vec::with_capacity(map.size_hint().unwrap_or(0));
                while let Some((key, values)) = map.next_entry::<Key, T>()? {
                    inner.push(FuncKeyValue { key, values });
                }

                if inner.is_empty() {
                    return Err(Error::custom("has no condition key"));
                }

                Ok(InnerFunc(inner))
            }
        }

        deserializer.deserialize_map(FuncVisitor::<T>(PhantomData))
    }
}
