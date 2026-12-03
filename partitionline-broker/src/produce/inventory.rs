//! Durable registrations for lazily created flat partition journals.

use super::{parse_filename, Config, Error};
use std::{
    fs::{self, File, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
};

pub(crate) const DIRECTORY: &str = ".partition-inventory-v1";

pub(super) struct Inventory(PathBuf);

impl Inventory {
    pub(super) fn open(config: &Config) -> Result<Option<Self>, Error> {
        let path = config.directory.join(DIRECTORY);
        match fs::symlink_metadata(&path) {
            Ok(info) if info.is_dir() && config.segment_limits.is_none() => {}
            Ok(_) => return Err(Error::InvalidStore),
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        for (index, entry) in fs::read_dir(&path)?.enumerate() {
            if index >= config.max_stores {
                return Err(Error::ResourceLimit);
            }
            let entry = entry?;
            let name = entry.file_name();
            parse_filename(name.to_str().ok_or(Error::InvalidStore)?)?;
            if !entry.file_type()?.is_file() || entry.metadata()?.len() != 0 {
                return Err(Error::InvalidStore);
            }
            match fs::symlink_metadata(config.directory.join(&name)) {
                Ok(info) if info.is_file() && info.len() > 0 => {}
                Ok(_) => return Err(Error::MissingRegisteredPartition),
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    return Err(Error::MissingRegisteredPartition);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(Some(Self(path)))
    }

    pub(super) fn exists(&self, name: &Path) -> Result<bool, Error> {
        Ok(self.0.join(name).try_exists()?)
    }

    pub(super) fn record(&self, name: &Path) -> Result<(), Error> {
        let marker = self.0.join(name);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&marker)
        {
            Ok(file) => file.sync_all()?,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                let info = fs::symlink_metadata(&marker)?;
                if !info.is_file() || info.len() != 0 {
                    return Err(Error::InvalidStore);
                }
                File::open(marker)?.sync_all()?;
            }
            Err(error) => return Err(error.into()),
        }
        // Retry the directory sync even if a previous attempt created the marker.
        File::open(&self.0)?.sync_all()?;
        Ok(())
    }
}

impl Config {
    /// Register existing flat journals when upgrading an exclusively owned store.
    /// Every later first append registers its journal before acknowledging data.
    pub fn initialize_partition_inventory(&self) -> Result<(), Error> {
        self.validate()?;
        if self.segment_limits.is_some() || !fs::symlink_metadata(&self.directory)?.is_dir() {
            return Err(Error::InvalidStore);
        }
        let path = self.directory.join(DIRECTORY);
        match fs::create_dir(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let inventory = Inventory::open(self)?.ok_or(Error::InvalidStore)?;
        let mut count = 0;
        for entry in fs::read_dir(&self.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            if name == DIRECTORY {
                continue;
            }
            count += 1;
            if count > self.max_stores {
                return Err(Error::ResourceLimit);
            }
            parse_filename(name.to_str().ok_or(Error::InvalidStore)?)?;
            if !entry.file_type()?.is_file() || entry.metadata()?.len() == 0 {
                return Err(Error::InvalidStore);
            }
            inventory.record(Path::new(&name))?;
        }
        File::open(&self.directory)?.sync_all()?;
        Ok(())
    }

    /// List the complete flat journal set in filename order on a stopped operator.
    /// Every file must have a durable registration; finish recovery before capturing a backup.
    pub fn registered_partition_journals(&self) -> Result<Vec<String>, Error> {
        self.validate()?;
        if !fs::symlink_metadata(&self.directory)?.is_dir() {
            return Err(Error::InvalidStore);
        }
        let inventory = Inventory::open(self)?.ok_or(Error::MissingPartitionInventory)?;
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            if name == DIRECTORY {
                continue;
            }
            if files.len() >= self.max_stores {
                return Err(Error::ResourceLimit);
            }
            let name = name.into_string().map_err(|_| Error::InvalidStore)?;
            parse_filename(&name)?;
            if !inventory.exists(Path::new(&name))? {
                return Err(Error::InvalidStore);
            }
            files.push(name);
        }
        files.sort_unstable();
        Ok(files)
    }

    /// Require an existing inventory and check all registrations before recovery.
    pub fn verify_partition_inventory(&self) -> Result<(), Error> {
        Inventory::open(self)?.ok_or(Error::MissingPartitionInventory)?;
        Ok(())
    }
}
