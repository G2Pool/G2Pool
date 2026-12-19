use super::*;

const ACCOUNT: &[u8] = b"wallet/account";
const WALLET_CATALOGUE: &[u8] = b"wallet/catalogue";
const WALLET_DERIVATION_FLOOR: &[u8] = b"wallet/derivation-floor";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SolutionIntent {
    pub bytes: Vec<u8>,
    pub native_only: bool,
}

impl Snapshot {
    pub fn wallet_catalogue(&self) -> Result<Option<Vec<u8>>> {
        self.inspect(|tx| self.reader.wallet_catalogue(tx))
    }
    pub(crate) fn wallet_derivation_floor(&self) -> Result<Option<u32>> {
        self.inspect(|tx| self.reader.wallet_derivation_floor(tx))
    }
}

impl SnapshotReader {
    fn wallet_catalogue(&self, tx: &RoTxn<'_>) -> Result<Option<Vec<u8>>> {
        Ok(self.aux.get(tx, WALLET_CATALOGUE)?.map(ToOwned::to_owned))
    }
    fn wallet_derivation_floor(&self, tx: &RoTxn<'_>) -> Result<Option<u32>> {
        self.aux
            .get(tx, WALLET_DERIVATION_FLOOR)?
            .map(|bytes| {
                let bytes = bytes
                    .try_into()
                    .map_err(|_| Error::Invalid("wallet derivation index encoding"))?;
                Ok(u32::from_be_bytes(bytes))
            })
            .transpose()
    }
    pub(crate) fn read_peers(&self) -> Result<Option<Vec<u8>>> {
        let tx = self.env.read_txn()?;
        Ok(self.aux.get(&tx, PEERS)?.map(ToOwned::to_owned))
    }
}

impl Store {
    pub fn wallet_account(&self) -> Result<Option<Point>> {
        let tx = self.reader.env.read_txn()?;
        self.reader
            .aux
            .get(&tx, ACCOUNT)?
            .map(|bytes| {
                bytes
                    .try_into()
                    .map_err(|_| Error::Invalid("wallet account encoding"))
            })
            .transpose()
    }
    pub fn wallet_catalogue(&self) -> Result<Option<Vec<u8>>> {
        let tx = self.reader.env.read_txn()?;
        self.reader.wallet_catalogue(&tx)
    }
    pub(crate) fn wallet_derivation_floor(&self) -> Result<Option<u32>> {
        let tx = self.reader.env.read_txn()?;
        self.reader.wallet_derivation_floor(&tx)
    }
    pub fn bind_wallet(&mut self, account: Point) -> Result<()> {
        let mut tx = self.reader.env.write_txn()?;
        if let Some(previous) = self.reader.aux.get(&tx, ACCOUNT)? {
            if previous != account {
                return Err(Error::Invalid("wallet seed does not match this store"));
            }
        } else {
            self.reader.aux.put(&mut tx, ACCOUNT, &account)?;
        }
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn publish_wallet_catalogue(
        &mut self,
        registration: &mut crate::wallet::CataloguePlan,
    ) -> Result<()> {
        let mut tx = self.reader.env.write_txn()?;
        self.stage_in(&mut tx, &registration.objects, false)?;
        if self.reader.aux.get(&tx, WALLET_CATALOGUE)? != registration.previous.as_deref() {
            return Err(Error::View);
        }
        let inventory = Key::new(Kind::Inventory, registration.inventory);
        self.check_closure(&mut tx, &BTreeSet::from([inventory]))?;
        self.reader
            .aux
            .put(&mut tx, WALLET_CATALOGUE, &registration.bytes)?;
        let previous_floor = self.reader.wallet_derivation_floor(&tx)?;
        if let Some(floor) = registration
            .derivation_floor
            .filter(|&floor| previous_floor.is_none_or(|previous| floor > previous))
        {
            self.reader
                .aux
                .put(&mut tx, WALLET_DERIVATION_FLOOR, &floor.to_be_bytes())?;
        }
        tx.commit()?;
        if let Some(rewards) = registration.reserved_rewards.take() {
            rewards.commit();
        }
        Ok(())
    }
    pub(crate) fn write_peers(&self, bytes: &[u8]) -> Result<()> {
        let mut tx = self.reader.env.write_txn()?;
        self.reader.aux.put(&mut tx, PEERS, bytes)?;
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn save_solution(
        &self,
        id: Id,
        bytes: &[u8],
        objects: &[Object],
        required: &BTreeSet<Key>,
    ) -> Result<bool> {
        if bytes.len() > MAX_PACKAGE_BYTES {
            return Err(Error::Capacity("solution intent"));
        }
        let mut tx = self.reader.env.write_txn()?;
        let row = prefixed_key(SOLUTION_PREFIX, &id);
        if let Some(previous) = self.reader.aux.get(&tx, &row)? {
            let (retained, payload) = solution_record(previous)?;
            if bytes != payload {
                return Err(Error::Invalid("solution intent changed"));
            }
            let retained = keys(retained)?.collect::<Result<BTreeSet<_>>>()?;
            self.check_closure(&mut tx, &retained)?;
            tx.commit()?;
            return Ok(false);
        }
        let mut required = required.clone();
        required.extend(objects.iter().map(|object| object.key));
        if required.len() as u64
            > self
                .limits
                .objects
                .saturating_add(SOLUTION_OBJECTS)
                .min(MAX_SOLUTION_KEYS)
        {
            return Err(Error::Capacity("solution intent"));
        }
        let mut record = Vec::with_capacity(4 + KEY_BYTES * required.len() + bytes.len());
        record.extend((required.len() as u32).to_be_bytes());
        for &key in &required {
            record.extend(key_bytes(key));
        }
        record.extend_from_slice(bytes);
        let mut count = 0;
        let mut journal_bytes = record.len() as u64;
        for existing in self.reader.aux.prefix_iter(&tx, SOLUTION_PREFIX)? {
            let (_, existing) = existing?;
            count += 1;
            journal_bytes = journal_bytes.saturating_add(existing.len() as u64);
        }
        if count >= SOLUTION_RECORDS || journal_bytes > SOLUTION_RESERVE_BYTES {
            return Err(Error::Capacity("solution journal"));
        }
        self.stage_in(&mut tx, objects, true)?;
        self.check_closure(&mut tx, &required)?;
        // The journal and object pages in excess of the ordinary cap share the reserve.
        let object_bytes = page_bytes(self.reader.objects.stat(&tx)?);
        if object_bytes
            .saturating_sub(self.limits.bytes)
            .saturating_add(journal_bytes)
            > SOLUTION_RESERVE_BYTES
        {
            return Err(Error::Capacity("solution journal"));
        }
        self.reader.aux.put(&mut tx, &row, &record)?;
        tx.commit()?;
        Ok(true)
    }
    pub(crate) fn solution(&self, id: Id) -> Result<Option<SolutionIntent>> {
        let tx = self.reader.env.read_txn()?;
        self.reader
            .aux
            .get(&tx, &prefixed_key(SOLUTION_PREFIX, &id))?
            .map(|bytes| {
                let (required, block) = solution_record(bytes)?;
                Ok(SolutionIntent {
                    bytes: block.to_vec(),
                    // Only locally verified native-only winners pin just their Core.
                    native_only: required == key_bytes(Key::new(Kind::Core, id)),
                })
            })
            .transpose()
    }
    pub(crate) fn pending_solutions(&self) -> Result<Vec<Id>> {
        let tx = self.reader.env.read_txn()?;
        let mut result = Vec::new();
        for row in self.reader.aux.prefix_iter(&tx, SOLUTION_PREFIX)? {
            let (key, _) = row?;
            result.push(
                key[SOLUTION_PREFIX.len()..]
                    .try_into()
                    .map_err(|_| Error::Invalid("solution key"))?,
            );
        }
        Ok(result)
    }
    pub(crate) fn finish_solution(&self, id: Id) -> Result<()> {
        let mut tx = self.reader.env.write_txn()?;
        self.reader
            .aux
            .delete(&mut tx, &prefixed_key(SOLUTION_PREFIX, &id))?;
        tx.commit()?;
        Ok(())
    }
}
